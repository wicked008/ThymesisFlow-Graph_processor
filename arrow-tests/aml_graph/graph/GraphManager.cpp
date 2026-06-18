#include "GraphManager.h"
#include <stdexcept>

#include <chrono>
using Clock = std::chrono::high_resolution_clock;
using TimePoint = std::chrono::time_point<Clock>;

using namespace std;

class CacheServerImpl final: public tf_grpc_cache::CacheServer::Service {
    grpc::Status GetFast(grpc::ServerContext* context, 
        const tf_grpc_cache::CacheRequestFast* request, 
        tf_grpc_cache::CacheReplyFast* response) override
    {
        // cout << "Inside server GetFast\n";
        GraphManager::ScanSharedTableFast(request->table_index(), request->vertex(),
            request->forward_graph(), response);

        return grpc::Status::OK;
    }

    grpc::Status Get(grpc::ServerContext* context, 
        const tf_grpc_cache::CacheRequest* request, 
        tf_grpc_cache::CacheReply* response) override
    {
        // cout << "Inside server Get\n";
        GraphManager::grpc_calls++;
        GraphManager::ScanSharedTable(request->table_index(), request->vertex(), 
            request->forward_graph(), response);
        return grpc::Status::OK;
    }
};

class CacheCallBackImpl final: public tf_grpc_cache::CacheServer::CallbackService {
    grpc::ServerUnaryReactor* Get(grpc::CallbackServerContext* context,
        const tf_grpc_cache::CacheRequest* request,
        tf_grpc_cache::CacheReply* response) override
    {
        // GraphManager::grpc_calls++;
        // cout << "\nIn async api server\t";
        // cout << endl << request->vertex();
        // if(request->forward_graph()){
        //     cout << " -> Getting from table: " << request->table_index() << endl; 
        // } else {
        //     cout << " -> Getting from reverse table: " << request->table_index() << endl; 
        // }
        GraphManager::ScanSharedTable(request->table_index(), request->vertex(),
            request->forward_graph(), response);
        auto* reactor = context->DefaultReactor();
        reactor->Finish(grpc::Status::OK);
        // cout << "payload for : " << request->table_index() << ": " << request->vertex() << endl;
        // cout << "\t" << response->adjacancy_list_size() << endl;
        // cout << "\tLeaving async api server\n";
        return reactor;   
    }
    
    grpc::ServerUnaryReactor* GetFast(grpc::CallbackServerContext* context,
        const tf_grpc_cache::CacheRequestFast* request,
        tf_grpc_cache::CacheReplyFast* response) override
    {
        // GraphManager::grpc_calls++;
        // cout << "\nIn fast async api server\t";
        // cout << endl << request->vertex();
        // if(request->forward_graph()){
        //     cout << " -> Getting from table fast: " << request->table_index() << endl; 
        // } else {
        //     cout << " -> Getting from reverse table fast: " << request->table_index() << endl; 
        // }
        GraphManager::ScanSharedTableFast(request->table_index(), request->vertex(),
            request->forward_graph(), response);
        auto* reactor = context->DefaultReactor();
        reactor->Finish(grpc::Status::OK);
        // cout << "payload for fast : " << request->table_index() << ": " << request->vertex() << endl;
        // cout << "\t" << response->adjacancy_list_size() << endl;
        // cout << "\tLeaving async fast api server\n";
        return reactor;   
    }
};

// Global server like how Philip did it
CacheServerImpl cache_server_service_sync;
CacheCallBackImpl cache_server_service;

/* ************************************************************************* */
CacheGrpcClient::CacheGrpcClient(std::shared_ptr<grpc::Channel> gChannel) 
    : stub_(tf_grpc_cache::CacheServer::NewStub(gChannel)), response_time(0), calls_count(0){}


void CacheGrpcClient::Get(u_int64_t table_index, u_int64_t vertex, bool forward_graph,
            vector<u_int64_t> &vertices, vector<vector<int64_t>> &times, int &byte_size)
{
    grpc::ClientContext context;
    grpc::Status status;
    tf_grpc_cache::CacheReply reply;
    tf_grpc_cache::CacheRequest request;
    // assert(vertex < 576777);
    request.set_table_index(table_index);
    request.set_vertex(vertex);
    request.set_forward_graph(forward_graph);
    GraphManager::r_cache_hit++;
    status = this->stub_->Get(&context, request, &reply);
    if(!status.ok()){
        // todo: error handling or print error
        std::cout << "A fail in cache grpc \n";
    }
    // if(forward_graph){
    //     cout << "\ngrpc stats for vertex (table): \t" << vertex << " (" << table_index << ")\n";
    // } else {
    //     cout << "\ngrpc stats for vertex (reverse table): \t" << vertex << " (" << table_index << ")\n";
    // }
    // Very inefficient(?) and iterative way of copying results over
    byte_size = reply.adjacancy_list_size();
    times = vector<vector<int64_t>>(reply.adjacancy_list_size());
    for(int i = 0; i < reply.adjacancy_list_size(); i++){
        // cout << "\t" << reply.adjacancy_list(i).vertex();
        vertices.push_back(reply.adjacancy_list(i).vertex());
        auto a_timestamp_list = reply.adjacancy_list(i);
        byte_size += a_timestamp_list.timestamp_size();
        for(int j = 0; j < a_timestamp_list.timestamp_size(); j++){
            times[i].push_back(a_timestamp_list.timestamp(j));
            // cout << "\t " << a_timestamp_list.timestamp(j); 
        }
        // cout << endl;
    }
    byte_size *= 8;
    return; // May need to change return type
}

// Makes asynchronous gRPC calls and filters the data in search time window
void CacheGrpcClient::GetAsync(vector<u_int64_t> &table_indices, u_int64_t vertex
    , int64_t trans_time, long min_time, bool forward_graph, bool cache_in_use
    , vector<bool> &cache_mask, vector<bool> &small_cache_mask
    , vector<CustomCache> *caches, vector<CustomCache> *caches_s
    , vector<u_int64_t> &result)
{
    // std::atomic_int16_t done_count = 0;
    int done_count = 0;
    int skipped = 0;
    std::condition_variable cv;
    std::mutex mu;
    std::vector<u_int64_t> v_only = {};
    std::vector<int> v_only_index = {};
    std::vector<int> v_full_index = {};
    
    std::vector<std::vector<u_int64_t>> v_only_(table_indices.size());
    std::vector<AdjacancyList> v_full_(2);
    // TimePoint t_start = Clock::now();
    // cout << "\n\t"<< vertex << " number of tables to call including skippable: " << table_indices.size() << endl;
    // cout << "\n\t"<< vertex << " calling from thread id: " << omp_get_thread_num() << endl;
    for(int i = 0; i < table_indices.size(); i++){
        if(cache_in_use && cache_mask[i]){
            ++skipped;
            continue;
        } else {
            cache_mask[i] = false;
        }  
        bool use_exact_tw = (i == 0 || i == table_indices.size()-1);
        if(!use_exact_tw){    // For approximate calls, i.e., vertices only
            auto *call = new AsyncFastCall();
            call->request.set_table_index(table_indices[i]);
            call->request.set_vertex(vertex);
            call->request.set_forward_graph(forward_graph);
            GraphManager::r_cache_hit++;
            this->stub_->async()->GetFast(
                &call->context, &call->request, &call->reply,
                [&, i, call](grpc::Status status) {
                    if(!status.ok()){
                        cout << "Some gRPC error in async when retrieving table FAST: " << table_indices[i] << endl;
                    } else {
                        for(int j = 0; j < call->reply.vertex_size(); j++){
                            v_only_[i].push_back(call->reply.vertex(j));
                        }
                    }
                    delete call;
                    std::lock_guard<std::mutex> lock(mu);
                    ++done_count;
                    cv.notify_all();
                }
            );
        } else {    // For full call, i.e., complete adjacancy lists
            auto *call = new AsyncCall();
            call->request.set_table_index(table_indices[i]);
            call->request.set_vertex(vertex);
            call->request.set_forward_graph(forward_graph);
            GraphManager::r_cache_hit++;
            this->stub_->async()->Get(
                &call->context, &call->request, &call->reply, 
                [&, i, call](grpc::Status status) {
                    int local_byte_size = 0;
                    if(!status.ok()){
                        cout << "Some gRPC error in async when retrieving table : " << table_indices[i] << endl;
                    } else {
                        int index = std::min(i, 1);
                        local_byte_size = call->reply.adjacancy_list_size();    // number of vertices
                        v_full_[index].timestamps = vector<vector<int64_t>>(call->reply.adjacancy_list_size());
                        for(int j = 0; j < call->reply.adjacancy_list_size(); j++){
                            v_full_[index].vertices.push_back(call->reply.adjacancy_list(j).vertex());
                            auto a_timestamp_list = call->reply.adjacancy_list(j);
                            local_byte_size += a_timestamp_list.timestamp_size();   // each timestamp
                            for(int k = 0; k < a_timestamp_list.timestamp_size(); k++){
                                v_full_[index].timestamps[j].push_back(a_timestamp_list.timestamp(k));
                            }
                        }
                        local_byte_size *= 8;
                    }
                    delete call;
                    std::lock_guard<std::mutex> lock(mu);
                    ++done_count;
                    cv.notify_all();
                }
            );
        }
    }
    int temp = table_indices.size() - skipped;
    // std::cout << "Waiting for results to come in\n";
    std::unique_lock lock(mu);
    cv.wait(lock, [&done_count, &table_indices, &vertex, &temp](){ 
        // cout << vertex << " inside cv.wait \n";  
        // return done_count == table_indices.size();});
        return done_count == temp;});
    
    // ++this->calls_count;
    // // cout << vertex << "\tSuccessfully received tables in async mode: " << done_count << "/" << table_indices.size() << endl;
    // TimePoint t_end = Clock::now();
    // double time_ms = chrono::duration<double, std::milli>(t_end-t_start).count();
    // #pragma omp critical
    // {
    //     this->response_time += time_ms;
    // }
    // if(temp > 0)
    //     cout << temp << " tables, async response time: " << time_ms << " [ms]\n";

    // Writting full writes in cache
    if(!cache_mask[0]){
        if(cache_in_use)
            caches->at(table_indices[0]).Write(vertex, v_full_[0].vertices, v_full_[0].timestamps);
        for(int i = 0; i < v_full_[0].vertices.size(); i++){
            for(auto &a_time: v_full_[0].timestamps[i]){
                if(a_time > trans_time)     break;
                if(min_time <= a_time){
                    result.push_back(v_full_[0].vertices[i]);
                    break;
                }
            }
        }
    }
    int temp_index = table_indices.size()-1;
    if(!cache_mask[temp_index] && temp_index > 0){
        if(cache_in_use)
            caches->at(table_indices[temp_index]).Write(vertex, v_full_[1].vertices, v_full_[1].timestamps);
        for(int i = 0; i < v_full_[1].vertices.size(); i++){
            for(auto &a_time: v_full_[1].timestamps[i]){
                if(a_time > trans_time)     break;
                if(min_time <= a_time){
                    result.push_back(v_full_[1].vertices[i]);
                    break;
                }
            }
        }

    }
    // assert(v_only_[0].size() == 0);
    // assert(v_only_[v_only_.size()-1].size() == 0);
    for(int i = 1; i < v_only_.size()-1; i++){
        if(cache_mask[i])   continue;
        if(cache_in_use)
            caches_s->at(table_indices[i]).Write(vertex, v_only_[i]);
        for(auto a_vertex: v_only_[i]){
            result.push_back(a_vertex);
        }
    }
}

// Method makes an asynchronous call and performs set intersection with "other"
void CacheGrpcClient::GetAsync(vector<u_int64_t> &table_indices, u_int64_t vertex
    , int64_t trans_time, long min_time, bool forward_graph, bool cache_in_use
    , vector<bool> &cache_mask, vector<bool> &small_cache_mask
    , vector<CustomCache> *caches, vector<CustomCache> *caches_s
    , vector<u_int64_t>& other, unordered_set<u_int64_t>& result)
{
    int done_count = 0;
    int skipped = 0;
    std::condition_variable cv;
    std::mutex mu;

    std::vector<std::vector<u_int64_t>> v_only_(table_indices.size());
    std::vector<AdjacancyList> v_full_(2);

    // TimePoint t_start = Clock::now();
    // cout << "\n\t"<< vertex << " number of tables to call including skippable: " << table_indices.size() << endl;
    // cout << "\n\t"<< vertex << " calling from thread id: " << omp_get_thread_num() << endl;
    for(int i = 0; i < table_indices.size(); i++){
        if(cache_in_use && cache_mask[i]){
            ++skipped;
            continue;
        } else {
            cache_mask[i] = false;
        }    
        
        bool use_exact_tw = (i == 0 || i == table_indices.size()-1);
        if(!use_exact_tw){    // For approximate calls, i.e., vertices only
            auto *call = new AsyncFastCall();
            call->request.set_table_index(table_indices[i]);
            call->request.set_vertex(vertex);
            call->request.set_forward_graph(forward_graph);
            GraphManager::r_cache_hit++;
            this->stub_->async()->GetFast(
                &call->context, &call->request, &call->reply,
                [&, i, call](grpc::Status status) {
                    vector<u_int64_t> local_vertices;
                    if(!status.ok()){
                        cout << "Some gRPC error in async when retrieving table FAST: " << table_indices[i] << endl;
                    } else {
                        for(int j = 0; j < call->reply.vertex_size(); j++){
                            v_only_[i].push_back(call->reply.vertex(j));
                        }
                    }
                    std::lock_guard<std::mutex> lock(mu);
                    done_count++;
                    delete call;
                    cv.notify_one();
                }
            );
        } else {    // For full call, i.e., complete adjacancy lists
            auto *call = new AsyncCall();
            call->request.set_table_index(table_indices[i]);
            call->request.set_vertex(vertex);
            call->request.set_forward_graph(forward_graph);
            GraphManager::r_cache_hit++;
            this->stub_->async()->Get(
                &call->context, &call->request, &call->reply, 
                [&, i, call](grpc::Status status) {
                    int local_byte_size = 0;
                    if(!status.ok()){
                        cout << "Some gRPC error in async when retrieving table : " << table_indices[i] << endl;
                    } else {
                        int temp_index = std::min(i, 1);
                        v_full_[temp_index].timestamps = std::vector<std::vector<int64_t>>(call->reply.adjacancy_list_size());
                        for(int j = 0; j < call->reply.adjacancy_list_size(); j++){
                            v_full_[temp_index].vertices.push_back(call->reply.adjacancy_list(j).vertex());
                            auto a_timestamp_list = call->reply.adjacancy_list(j);
                            for(int k = 0; k < a_timestamp_list.timestamp_size(); k++){
                                v_full_[temp_index].timestamps[j].push_back(a_timestamp_list.timestamp(k));
                            }
                        }
                    }
                    std::lock_guard<std::mutex> lock(mu);
                    done_count++;
                    delete call;
                    cv.notify_one();
                }
            );
        }
    }
    // std::cout << "Waiting for results to come in\n";
    int tables_to_fetch = table_indices.size() - skipped;
    std::unique_lock lock(mu);
    cv.wait(lock, [&done_count, &tables_to_fetch, &vertex](){ 
        // cout << vertex << " inside cv.wait \n";    
        return done_count == tables_to_fetch;});
    
    // TimePoint t_end = Clock::now();
    // ++this->calls_count;
    // double time_ms = chrono::duration<double, std::milli>(t_end-t_start).count();
    // #pragma omp critical
    // {
    //     this->response_time += time_ms;
    // }
    // if(tables_to_fetch > 0)
    //     cout << tables_to_fetch << " tables, async (1) response time: " << time_ms << " [ms]\n";
    
    // Start processing data here outside the gRPC's internal threadpool
    // Writting full writes in cache
    if(!cache_mask[0]){
        if(cache_in_use)
            caches->at(table_indices[0]).Write(vertex, v_full_[0].vertices, v_full_[0].timestamps);
        for(int i = 0; i < v_full_[0].vertices.size(); i++){
            for(auto &a_time: v_full_[0].timestamps[i]){
                if(a_time > trans_time)     break;
                if(min_time <= a_time){
                    for(auto &a: other){
                        if(a == v_full_[0].vertices[i]){
                            result.insert(a);
                            break;
                        }
                    }
                    break;
                }
            }
        }
    }
    int temp_index = table_indices.size()-1;
    if(!cache_mask[temp_index] && temp_index > 0){
        if(cache_in_use)
            caches->at(table_indices[temp_index]).Write(vertex, v_full_[1].vertices, v_full_[1].timestamps);
        for(int i = 0; i < v_full_[1].vertices.size(); i++){
            for(auto &a_time: v_full_[1].timestamps[i]){
                if(a_time > trans_time)     break;
                if(min_time <= a_time){
                    for(auto &a: other){
                        if(a == v_full_[1].vertices[i]){
                            result.insert(a);
                            break;
                        }
                    }
                    break;
                }
            }
        }

    }
    assert(v_only_[0].size() == 0);
    assert(v_only_[v_only_.size()-1].size() == 0);
    for(int i = 1; i < v_only_.size()-1; i++){
        if(cache_mask[i])   continue;
        if(cache_in_use)
            caches_s->at(table_indices[i]).Write(vertex, v_only_[i]);
        for(auto &a: other){
            for(auto a_vertex: v_only_[i]){
                if(a == a_vertex){
                    result.insert(a);
                    break;
                }
            }
        }
    }

    // cout << vertex << "\tSuccessfully received AND PROCESSED tables in async mode: " << done_count << "/" << table_indices.size() << endl;
}


// Unused at the moment since there's only a "full" cache
void CacheGrpcClient::GetFast(u_int64_t table_index, u_int64_t vertex, bool forward_graph,
            vector<u_int64_t> &vertices)
{
    grpc::ClientContext context;
    grpc::Status status;
    tf_grpc_cache::CacheReplyFast reply;
    tf_grpc_cache::CacheRequestFast request;

    request.set_table_index(table_index);
    request.set_vertex(vertex);
    request.set_forward_graph(forward_graph);
    
    status = this->stub_->GetFast(&context, request, &reply);
    if(!status.ok()){
        // todo: error handling or print error
        cout << "Something went wrong in sync gRPC GetFast\n";
    }

    // Very inefficient and iterative way of copying results over
    for(int i = 0; i < reply.vertex_size(); i++){
        vertices.push_back(reply.vertex(i));
    }

    return; // May need to change return type
}


/* ************************************************************************* */
// Initialization of static members(?)
std::unique_ptr<grpc::Server> GraphManager::cache_server;
vector<ArrowPointers> GraphManager::raw_arrow_graphs_shared;
vector<ArrowPointers> GraphManager::raw_r_arrow_graphs_shared;
std::atomic_int GraphManager::grpc_calls = 0;
std::atomic_int GraphManager::r_cache_hit = 0;

GraphManager::GraphManager()
{

    this->unique_bank_ids= {};
    this->bank_count = 0;

    this->graph = {};
    this->r_graph = {};

    this->time_window_size = 24 *3600; //Default Arrow table window of 24h
    this->latest_time = 0;
    this->time_last_table_update = 0;
    this->time_next_table_update = 0;
    
    // this->transaction_buffer = {};
    // this->transaction_r_buffer = {};
    this->time_range = {};
    this->arrow_graphs = {};
    this->arrow_r_graphs = {};
    this->memory_pool = nullptr;
    
    this->remote_memory_pool = nullptr;
    vector<u_int64_t*> remote_targets = {};
    vector<int64_t*> remote_t_times = {};
    vector<u_int64_t*> remote_sources = {};
    vector<int64_t*> remote_s_times = {}; 
}

vector<unordered_map<u_int64_t, deque<int64_t>>>& GraphManager::GetGraph()
{
    return this->graph;
}


GraphManager::GraphManager(vector<row> transactions, unordered_map<u_int64_t, u_int64_t> unique_ids
    , int number_trans, shared_ptr<arrow::MemoryPool> memory_pool
    , shared_ptr<arrow::MemoryPool> remote_memory_pool
)
{
    this->unique_bank_ids = unique_ids;
    this->bank_count = unique_ids.size();
    cout << unique_bank_ids.size() << endl;
    this->time_window_size = 24*3600;
    this->latest_time = transactions[0].timestamp;
    this->time_last_table_update = this->latest_time-1;
    this->time_next_table_update = this->time_last_table_update + this->time_window_size +1;

    this->graph = vector<std::unordered_map<u_int64_t, deque<int64_t>>>(this->unique_bank_ids.size());
    this->r_graph = vector<std::unordered_map<u_int64_t, deque<int64_t>>>(this->unique_bank_ids.size());
    this->UpdateAllGraphs(transactions, number_trans);
    // cout << "added transactions count: " << transactions.size();

    this->memory_pool = memory_pool;
    
    this->remote_memory_pool = remote_memory_pool;
    vector<u_int64_t*> remote_targets = {};
    vector<int64_t*> remote_t_times = {};
    vector<u_int64_t*> remote_sources = {};
    vector<int64_t*> remote_s_times = {}; 

    this->search_window = 0;
}

GraphManager::GraphManager(unordered_map<u_int64_t, u_int64_t> unique_ids
    , shared_ptr<arrow::MemoryPool> memory_pool
    , shared_ptr<arrow::MemoryPool> remote_memory_pool
    , const char* grpc_address
)
{
    this->unique_bank_ids = unique_ids;
    this->bank_count = unique_ids.size();
    cout << unique_bank_ids.size() << endl;
    this->time_window_size = 24*3600;
    this->latest_time = 0;
    this->time_last_table_update = 0;
    this->time_next_table_update = 0;

    this->graph = vector<std::unordered_map<u_int64_t, deque<int64_t>>>(this->unique_bank_ids.size());
    this->r_graph = vector<std::unordered_map<u_int64_t, deque<int64_t>>>(this->unique_bank_ids.size());

    this->memory_pool = memory_pool;

    this->remote_memory_pool = remote_memory_pool;
    vector<u_int64_t*> remote_targets = {};
    vector<int64_t*> remote_t_times = {};
    vector<u_int64_t*> remote_sources = {};
    vector<int64_t*> remote_s_times = {}; 

    this->search_window = 0;

    this->cache_count = std::vector<std::unordered_map<u_int64_t, u_int64_t>>(30);
    this->caches = vector<CustomCache>(30);
    this->r_caches = vector<CustomCache>(30);
    
    this->caches_s = vector<CustomCache>(30, CustomCache(true));
    this->r_caches_s = vector<CustomCache>(30, CustomCache(true));

    for(int i = 0; i < 30; ++i){
        assert(this->caches[i].ejection_mode == EjectionMode::LFU_LRU);
        assert(this->r_caches[i].ejection_mode == EjectionMode::LFU_LRU);
        assert(this->caches_s[i].ejection_mode == EjectionMode::LFU_LRU);
        assert(this->r_caches_s[i].ejection_mode == EjectionMode::LFU_LRU);
    }

    this->graph_config.run_mode = RunMode::LOCAL_ARROW;
    this->graph_config.skip_remote_init = true;
    this->graph_config.detect_scatter_gather = true;

    if (grpc_address != nullptr) {
        this->is_server = false;
        this->graph_config.run_mode = RunMode::GRPC_ASYNC;
        // this->client = std::make_shared<CacheGrpcClient>(
        //     grpc::CreateChannel(grpc_address, grpc::InsecureChannelCredentials()));
    }
}


GraphManager::GraphManager(const GraphManager& old)
{
    // Everything should be copied over
    this->unique_bank_ids = old.unique_bank_ids;
    this->bank_count = old.unique_bank_ids.size();
    this->time_window_size = old.time_window_size;
    this->latest_time = old.latest_time;
    this->time_last_table_update = old.time_last_table_update;
    this->time_next_table_update = old.time_next_table_update;

    this->graph = old.graph;
    this->r_graph = old.r_graph;

    // except for memory pools
    this->memory_pool = old.memory_pool;
    this->remote_memory_pool = old.remote_memory_pool;

    std::cout << "Number of arrow graphs during copying: " << old.arrow_graphs.size() << endl;
    this->time_range = old.time_range;
    this->arrow_graphs = old.arrow_graphs;
    this->arrow_r_graphs = old.arrow_r_graphs;
    this->remote_targets = old.remote_targets;
    this->remote_t_times = old.remote_t_times;
    this->remote_sources = old.remote_sources;
    this->remote_s_times = old.remote_s_times;

    this->transaction_log = old.transaction_log;

    this->cache_count = std::vector<std::unordered_map<u_int64_t, u_int64_t>>(30);
    this->caches = vector<CustomCache>(30);
    this->r_caches = vector<CustomCache>(30);

    this->caches_s = vector<CustomCache>(30, true);
    this->r_caches_s = vector<CustomCache>(30, true);
    // this->client = old.client;

    this->graph_config = old.graph_config;

    std::cout << "Copy completed!\n";
}

void GraphManager::SetSearchWindow(int64_t a)
{
    this->search_window = a;
}

void GraphManager::UseRemote(bool use_remote)
{
    if(use_remote){
        if(this->remote_memory_pool == nullptr){
                cout << "No remote memory pool!\n";
                this->graph_config.run_mode = RunMode::REMOTE_TF;
                return;
        } else {
            this->graph_config.run_mode = RunMode::REMOTE_TF;
        }
    } else {
        this->graph_config.run_mode = RunMode::LOCAL_RT;
    }
}

void GraphManager::SetSkipRemote(bool skip_remote)
{
    this->graph_config.skip_remote_init = skip_remote;
}

void GraphManager::MoveRemoteData(vector<u_int64_t*>& new_r_targets, vector<int64_t*>& new_r_target_times
    , vector<u_int64_t*>& new_r_sources, vector<int64_t*>& new_r_source_times)
{
    new_r_targets = std::move(this->remote_targets);
    new_r_target_times = std::move(this->remote_t_times);
    new_r_sources = std::move(this->remote_sources);
    new_r_source_times = std::move(this->remote_s_times);
}

void GraphManager::AssignRemoteData(vector<u_int64_t*>& new_r_targets, vector<int64_t*>& new_r_target_times
    , vector<u_int64_t*>& new_r_sources, vector<int64_t*>& new_r_source_times)
{
    this->remote_targets = std::move(new_r_targets);
    this->remote_t_times = std::move(new_r_target_times);
    this->remote_sources = std::move(new_r_sources);
    this->remote_s_times = std::move(new_r_source_times);
    
    this->graph_config.skip_remote_init = true;
}

void GraphManager::SetCacheEjectionPolicy(EjectionMode ejection_mode)
{
    for(int i = 0; i < this->caches.size(); ++i){
        this->caches[i].ejection_mode = ejection_mode;
        this->r_caches[i].ejection_mode = ejection_mode;
        this->caches_s[i].ejection_mode = ejection_mode;
        this->r_caches_s[i].ejection_mode = ejection_mode;
    }
}


void GraphManager::SetCacheSize(int new_size)
{
    this->graph_config.use_cache = true;
    int num_caches = this->caches.size();

    this->caches = vector<CustomCache>(30, CustomCache(false, new_size));
    this->r_caches = vector<CustomCache>(30, CustomCache(false, new_size));

    this->caches_s = vector<CustomCache>(30, CustomCache(true, new_size));
    this->r_caches_s = vector<CustomCache>(30, CustomCache(true, new_size));

}


// Create number of synchronous gRPC channels
void GraphManager::CreateGrpcChannels(int num_channels)
{
    for(int i = 0; i < num_channels; i++){
        grpc::ChannelArguments arguments;
        arguments.SetInt("channel_id", i);
        switch(this->graph_config.run_mode){
            case RunMode::REMOTE_TF:
                this->private_clients.push_back(std::make_shared<CacheGrpcClient>(
                    // grpc::CreateChannel("127.0.0.1:6002", grpc::InsecureChannelCredentials(), arguments));
                    grpc::CreateCustomChannel("172.20.32.88:6002", grpc::InsecureChannelCredentials(), arguments))
                );
            default:
                this->private_clients.push_back(std::make_shared<CacheGrpcClient>(
                    // grpc::CreateChannel("127.0.0.1:6002", grpc::InsecureChannelCredentials(), arguments));
                    grpc::CreateCustomChannel("127.0.0.1:6002", grpc::InsecureChannelCredentials(), arguments))
                );
                break;
        }
        this->private_clients.push_back(std::make_shared<CacheGrpcClient>(
            // grpc::CreateChannel("127.0.0.1:6002", grpc::InsecureChannelCredentials(), arguments));
            grpc::CreateCustomChannel("127.0.0.1:6002", grpc::InsecureChannelCredentials(), arguments))
        );
    }
}


arrow::Status GraphManager::AddTransactionBatch(vector<row>& transactions, int number_trans, int offset)
{
    // assert(transactions[offset].timestamp >= this->latest_time);
    if(this->latest_time == 0){
        this->time_last_table_update = transactions[offset].timestamp - 1;
        this->time_next_table_update = transactions[offset].timestamp + this->time_window_size;
    }
    this->latest_time = transactions[offset].timestamp;

    // this->UpdateBuffers(transactions, number_trans, offset);
    
    this->UpdateAllGraphs(transactions, number_trans, offset);
    
    this->active_tables.clear();

    return arrow::Status::OK();
}


// Inserts new transactions & Ejects transactions older than an active time window
void GraphManager::UpdateAllGraphs(vector<row>& transactions, int number_trans, int offset)
{
    assert(this->graph.size() == unique_bank_ids.size());
    assert(this->r_graph.size() == unique_bank_ids.size());

    // Insert transactionlocal_managers
    auto index_end = offset + number_trans;
    for (int i = offset; i < index_end; i++){
        auto u = this->unique_bank_ids[transactions[i].from];
        auto v = this->unique_bank_ids[transactions[i].to];
        auto t = transactions[i].timestamp;
        // Skipping insertion of circular transactions
        if(u == v){
            this->cnt_skipped++;
            continue;
        }

        this->graph[u][v]
            .push_back(static_cast<long>(t));

        this->r_graph[v][u]
            .push_back(static_cast<long>(t));
        this->cnt_native++;
        // TEMP LOCATION
        this->transaction_log.emplace_back(edge{u, v, t});
    }

    // Check if Arrow tables need to be created
    // Time to create another Arrow table
    if (this->latest_time > this->time_next_table_update){
        assert(this->memory_pool != nullptr);
        arrow::Status st;
        // cout << "Creating an arrow graph at t=" << this->latest_time << endl;
        this->time_range.emplace_back(this->time_last_table_update, this->time_next_table_update);
        st = this->CreateArrowGraph(this->memory_pool.get());
        if (!st.ok())   cout << "*****\tFailed to create local arrow tables for some reason\n";
        
        // Work around due to non-working free/realloc of remote memory
        if(!this->graph_config.skip_remote_init && this->graph_config.run_mode == RunMode::REMOTE_TF){
            st = this->CreateRemoteArrowGraph(this->remote_memory_pool.get(), this->arrow_graphs.size()-1, true, false);
            if (!st.ok())   cout << "*****\tFailed to create remote arrow tables for some reason\n";

            st = this->CreateRemoteArrowGraph(this->remote_memory_pool.get(), this->arrow_graphs.size()-1, false, false);
            if (!st.ok())   cout << "*****\tFailed to create REVERSE remote arrow tables for some reason\n";
        }
        
        // cout << this->time_last_table_update << " + " << this->time_window_size << " == " << this->time_next_table_update << endl;
        // assert((this->time_last_table_update+this->time_window_size) == this->time_next_table_update);
        this->time_last_table_update = this->time_next_table_update;
        this->time_next_table_update += this->time_window_size;
    }   
    // Eject Transactions
    auto min_time = this->latest_time - this->time_window_size;
    int counter = 0;
    // cout << "Clearning transactions from transaction log, old size: " << this->transaction_log.size() << endl;
    // NEW VERSION: Only specific transactions are removed, doesn't involve complete scan
    while(!this->transaction_log.empty() && this->transaction_log.front().time < min_time){
        this->graph[transaction_log.front().from][this->transaction_log.front().to].pop_front();
        this->r_graph[transaction_log.front().to][this->transaction_log.front().from].pop_front();
        this->transaction_log.pop_front();
        counter++;
        this->cnt_native--;
    }
    // cout << "Ejected transactions: " << counter << endl;
}


// Creates V2 table, but from native graph instead of "transaction buffer" 
arrow::Status GraphManager::CreateArrowGraph(arrow::MemoryPool* pool, bool debug)
{
    assert(pool != nullptr);
    int cnt, cnt2;
    int byte_size = 0, byte_size2 = 0;
    auto current_time_range = this->time_range.back();
    // cout << "Time range of transactions being inserted in arrow: " << current_time_range.first << " t/m " << current_time_range.second << endl;
    shared_ptr<arrow::Field> bank_source, transaction_time, bank_target;
    shared_ptr<arrow::Schema> schema;

    // For arrow graph
    bank_target = arrow::field("target account ID", arrow::list(arrow::int64()));
    transaction_time = arrow::field("time", arrow::list(arrow::list(arrow::uint64())));
    
    arrow::ListBuilder target_list_builder(pool, make_shared<arrow::UInt64Builder>(pool));
    arrow::UInt64Builder* target_builder = 
        static_cast<arrow::UInt64Builder*>(target_list_builder.value_builder());

    shared_ptr<arrow::Int64Builder> time_builder = make_shared<arrow::Int64Builder>(pool);
    auto time_inner_list_builder = make_shared<arrow::ListBuilder>(pool, time_builder);
    arrow::ListBuilder time_outer_list_builder(pool, time_inner_list_builder);
    
    // For reverse arrow graph
    bank_source = arrow::field("source account ID", arrow::list(arrow::int64()));

    arrow::ListBuilder source_list_builder(pool, make_shared<arrow::UInt64Builder>(pool));
    arrow::UInt64Builder* source_builder = 
        static_cast<arrow::UInt64Builder*>(source_list_builder.value_builder());
    

    std::unordered_map<u_int64_t, vector<int64_t>> temp_graph, temp_r_graph;

    cnt = 0;
    vector<int64_t> times_list;
    for (int i = 0; i < this->bank_count; i++){
        ARROW_RETURN_NOT_OK(target_list_builder.Append());
        ARROW_RETURN_NOT_OK(time_outer_list_builder.Append());

        for (auto &targets_kv: this->graph[i]){
            times_list.clear();
            for (auto &time: targets_kv.second){
                if(time > current_time_range.first && time <= current_time_range.second){
                    times_list.push_back(time);
                    cnt++;
                    this->cnt_arrow++;
                }
            }
            if(!times_list.empty()){
                byte_size += 1 + times_list.size();
                ARROW_RETURN_NOT_OK(target_builder->Append(targets_kv.first));
                ARROW_RETURN_NOT_OK(time_inner_list_builder->Append());
                for(auto &t: times_list){
                    ARROW_RETURN_NOT_OK(time_builder->Append(t));
                }
            }
        }
    }

    shared_ptr<arrow::Array> targets_array, times_array;
    ARROW_RETURN_NOT_OK(target_list_builder.Finish(&targets_array));
    ARROW_RETURN_NOT_OK(time_outer_list_builder.Finish(&times_array)); // Builder is reset for reuse
    schema = arrow::schema({bank_target, transaction_time});

    // shared_ptr<arrow::Table> tmp_table = arrow::Table::Make(schema, {targets_array, times_array});
    // tmp_table->ToString();
    this->arrow_graphs.emplace_back(arrow::Table::Make(schema, {targets_array, times_array}));
    if (debug){
        cout << "\nSuccessfully created an Arrow table graph!\n";
        cout << this->arrow_graphs.back()->ToString();
    }

    cnt2 = 0;
    for (int i = 0; i < this->bank_count; i++){
        ARROW_RETURN_NOT_OK(source_list_builder.Append());
        ARROW_RETURN_NOT_OK(time_outer_list_builder.Append());

        for (auto &sources_kv: this->r_graph[i]){
            times_list.clear();
            for(auto &time: sources_kv.second){
                if(time > current_time_range.first && time <= current_time_range.second){
                    times_list.push_back(time);
                    cnt2++;
                }
            }
            if(!times_list.empty()){
                byte_size2 += 1 + times_list.size();
                ARROW_RETURN_NOT_OK(source_builder->Append(sources_kv.first));
                ARROW_RETURN_NOT_OK(time_inner_list_builder->Append());
                for(auto &t: times_list){
                    ARROW_RETURN_NOT_OK(time_builder->Append(t));
                }
            }
        }
    }
    assert(cnt == cnt2);
    assert(byte_size == byte_size2);

    shared_ptr<arrow::Array> sources_array, times_array_2;
    ARROW_RETURN_NOT_OK(source_list_builder.Finish(&sources_array));
    ARROW_RETURN_NOT_OK(time_outer_list_builder.Finish(&times_array_2));
    schema = arrow::schema({bank_source, transaction_time});

    this->arrow_r_graphs.emplace_back(arrow::Table::Make(schema, {sources_array, times_array_2}));
    if (debug){
        cout << "\nSuccessfully created a Reverse Arrow table graph!\n";
        cout << this->arrow_r_graphs.back()->ToString();
    }

    cout << "Successfully added a set of Arrow table graphs! [" 
        << this->arrow_graphs.size() <<"]\n";
    cout << "# Transactions added in Arrow table: " << cnt << ", " << (byte_size*8)/(1024*1024) << " [Mbytes]" << endl;
    return arrow::Status::OK();
}


// Doesn't create arrow tables, but allocates the data in remote region
arrow::Status GraphManager::CreateRemoteArrowGraph(arrow::MemoryPool* remote_pool, int index, bool is_normal, bool debug)
{
    if(remote_pool == nullptr){
        // if(is_normal)   cout<< "Skipped creating a remote graph\n";
        // else    cout << "Skipped Creating a Reverse remote graph\n";
        throw std::runtime_error("remote pool is not assigned correctly");
        return arrow::Status::OK();
    }

    shared_ptr<arrow::Table> table;
    if(is_normal) {
        table = this->arrow_graphs[index];
    } else {
        table = this->arrow_r_graphs[index];
    }
    auto first_column = static_pointer_cast<arrow::ListArray>(table->column(0)->chunk(0));
    auto first_column_list = static_pointer_cast<arrow::UInt64Array>(first_column->values());
    auto first_column_data = first_column_list->raw_values();
    auto col_size = align_up(first_column_list->length()*8, 128); // in bytes

    u_int64_t* col_1;
    ARROW_RETURN_NOT_OK(remote_pool->Allocate(col_size, (uint8_t**)&col_1));
    for(int i = 0; i < first_column_list->length(); i++){
        col_1[i] = first_column_data[i];
    }

    auto second_column = static_pointer_cast<arrow::ListArray>(table->column(1)->chunk(0));
    auto second_column_list_outer = static_pointer_cast<arrow::ListArray>(second_column->values());
    auto second_column_list_inner = static_pointer_cast<arrow::Int64Array>(second_column_list_outer->values());
    col_size = align_up(second_column_list_inner->length()*8, 128); // in bytes
    auto second_column_data = second_column_list_inner->raw_values();

    int64_t* col_2;
    ARROW_RETURN_NOT_OK(remote_pool->Allocate(col_size, (uint8_t**)&col_2)); 
    for(int i = 0; i < second_column_list_inner->length(); i++){
        col_2[i] = second_column_data[i];
    }

    if(is_normal){
        this->remote_targets.push_back(col_1);
        this->remote_t_times.push_back(col_2);
    } else {
        this->remote_sources.push_back(col_1);
        this->remote_s_times.push_back(col_2);
    }
    cout << "Number of remote table datas: " << this->remote_targets.size() << endl;
    
    if(debug){
        if (is_normal){
            cout << "Address of new remote targets and their times: " 
                << this->remote_targets.back() << " & " << this->remote_t_times.back() << endl;
        } else {
            cout << "Address of new remote sources and their times: " 
                << this->remote_sources.back() << " & " << this->remote_s_times.back() << endl;
        }
    }
    return arrow::Status::OK();
}


void GraphManager::ProcessBatch(vector<row>& transactions, int number_trans
    , int offset, int num_threads, int32_t* sg_bins, int32_t* ce_bins)
{
    int offset_end = offset + number_trans;
    omp_set_num_threads(num_threads);
    if(this->graph_config.real_time){
        vector<ArrowPointers> arrow_pointers = {}, arrow_r_pointers = {};
        this->active_tables.clear();
        if (this->search_window > 24*3600){
            int min_tw = this->latest_time - this->search_window;
            for (int i = 0; i < this->arrow_graphs.size(); i++){
                if (min_tw <= this->time_range[i].second){
                    this->active_tables.push_back(i);
                }
            }
        }
        this->ExtractArrowData(this->active_tables, arrow_pointers, false);
        this->ExtractArrowData(this->active_tables, arrow_r_pointers, true);
        if(this->graph_config.detect_scatter_gather){
            assert(sg_bins != nullptr);
            #pragma omp parallel
            {
                #pragma omp single
                {
                    #pragma omp taskloop shared(sg_bins, ce_bins) \
                        grainsize(16)
                        // num_tasks(128)
                    for(int i = offset; i < offset_end; i++){
                        this->DetectScatterGather(transactions[i], this->search_window, sg_bins
                            , arrow_pointers, arrow_r_pointers);
                    }
                    #pragma omp taskwait
                }
            }
        }
        if(this->graph_config.detect_cycles){
            assert(ce_bins != nullptr);
            #pragma omp parallel
            {
                #pragma omp single
                {
                    #pragma omp taskloop shared(sg_bins, ce_bins) \
                    grainsize(16)
                    // num_tasks(128)
                    for(int i = offset; i < offset_end; i++){
                        vector<u_int64_t> path = {};   
                        this->DetectCycle(transactions[i], this->search_window, path, 10, ce_bins, arrow_pointers);
                    }
                    #pragma omp taskwait
                }
            }
        }
    } else {
        if(this->graph_config.detect_scatter_gather){
            #pragma omp parallel
            {
                #pragma omp single
                {
                    #pragma omp taskloop shared(sg_bins) \
                        grainsize(16)
                        // num_tasks(128)
                    for(int i = offset; i < offset_end; i++){
                        this->DetectScatterGatherOffline(transactions[i], this->search_window, sg_bins);
                    }
                    #pragma omp taskwait
                }
            }
        }
        if(this->graph_config.detect_cycles){
            #pragma omp parallel
            {
                #pragma omp single
                {
                    #pragma omp taskloop shared(ce_bins) \
                        grainsize(16)
                        // num_tasks(128)
                    for(int i = offset; i < offset_end; i++){
                        vector<u_int64_t> path = {};   
                        this->DetectCycleOffline(transactions[i], this->search_window, path, 10, ce_bins);
                    }
                    #pragma omp taskwait
                }
            }
        }
    }

    // int total_count = 0;
    // int zero_count = 0;
    // for(int j = 0; j < this->caches_s.size(); j++){
    //     if(this->caches_s[j].GetSize() != 0){
    //         // cout << "\n#" << j << " Small Cache size (bytes)= " << this->caches_s[j].GetSize() << endl;
    //         total_count += this->caches_s[j].GetSize();
    //         // this->caches_s[j].PrintCounterStats();
    //         cout << j << "# caches S size: " << this->caches_s[j].GetSize() << endl;
    //         cout <<  "\t# zero size cachelines: " << this->caches_s[j].zero_count << endl;
    //         zero_count += this->caches_s[j].zero_count;
    //     }
    // }
    // if (total_count > 0)
    //     cout << "****** Total small caches size: " << total_count << " , zeros: "<< zero_count<< endl;
    
    // // total_count = 0;
    // // for(int j = 0; j < this->r_caches_s.size(); j++){
    // //     if(this->r_caches_s[j].GetSize() != 0){
    // //         // cout << "\n#" << j << " Small Cache size (bytes)= " << this->caches_s[j].GetSize() << endl;
    // //         total_count += this->r_caches_s[j].GetSize();
    // //         // this->caches_s[j].PrintCounterStats();
    // //     }
    // // }
    // // cout << "****** Total small caches size Reverse: " << total_count << endl;

    // zero_count = 0;
    // total_count = 0;
    // for(int j = 0; j < this->caches.size(); j++){
    //     if(this->caches[j].GetSize() != 0){
    //         // cout << "\n#" << j << " Cache size (bytes)= " << this->caches[j].GetSize() << endl;
    //         total_count += this->caches[j].GetSize();
    //         // this->caches[j].PrintCounterStats();
    //         cout << j << "# caches F size: " << this->caches[j].GetSize() << endl;
    //         cout <<  "\t# zero size cachelines: " << this->caches[j].zero_count << endl;
    //         zero_count += this->caches[j].zero_count;
    //     }
    // }
    // if(total_count > 0)
    //     cout << "****** Total full caches size: " << total_count << " , zeroes: " << zero_count << endl << endl;
    
    // // total_count = 0;
    // // for(int j = 0; j < this->r_caches.size(); j++){
    // //     if(this->r_caches[j].GetSize() != 0){
    // //         // cout << "\n#" << j << " Cache size (bytes)= " << this->caches[j].GetSize() << endl;
    // //         total_count += this->r_caches[j].GetSize();
    // //         // this->caches[j].PrintCounterStats();
    // //     }
    // // }
    // // cout << "****** Total full caches size Reverse: " << total_count << endl;

    return;
}

void GraphManager::DetectScatterGather(row& transaction, long window_size
    , int32_t* bins, vector<ArrowPointers> &arrow_pts
    , vector<ArrowPointers> &arrow_r_pts)
{
    if (transaction.from == transaction.to) return;     // Skipping processing of circular transactions
    
    assert(bins != nullptr);
    u_int64_t u = this->unique_bank_ids[transaction.from];
    u_int64_t v = this->unique_bank_ids[transaction.to];
    int64_t tran_time = transaction.timestamp;

    // Getting arrow metadata & data raw pointers
    long min_tw = transaction.timestamp - window_size;
    long min_tw_graph = min_tw;
    vector<u_int64_t> u_prev, v_prev, w_next, u_next, v_next, w_prev;

    // Find which arrow tables must be used 
    vector<u_int64_t> &arrow_indices = this->active_tables;
    // Use arrow if window size is greater than some time window, 24h for now
    if (window_size > 24*3600){
        if (!arrow_indices.empty()){
            min_tw_graph = this->time_last_table_update;
        }
    }
    int num_tables = arrow_indices.size();
    // Phase 1
    bool use_exact_tw = true;
    this->ScanGraph(u, tran_time, min_tw_graph, true, u_next);
    this->ScanGraph(v, tran_time, min_tw_graph, true, v_next);
    if(num_tables != 0){
        switch (this->graph_config.run_mode) {
            case RunMode::GRPC_ASYNC:
                this->ScanArrowTableGRPC(arrow_indices, u, tran_time, min_tw, true, u_next);
                this->ScanArrowTableGRPC(arrow_indices, v, tran_time, min_tw, true, v_next);
                break;
            case RunMode::GRPC_SYNC:
                for(int i = 0; i < num_tables; i++){    
                    use_exact_tw = (i == 0 || i == arrow_indices.size()-1);
                    this->ScanArrowTableGRPC(arrow_indices[i], u, tran_time, min_tw, true, u_next, use_exact_tw);
                    this->ScanArrowTableGRPC(arrow_indices[i], v, tran_time, min_tw, true, v_next, use_exact_tw);
                }
                break;
            // In other cases the same methods are called.
            default:
                for(int i = 0; i < num_tables; i++){    
                    use_exact_tw = (i == 0 || i == arrow_indices.size()-1);
                    this->ScanArrowTableRaw(arrow_indices[i], u, tran_time, min_tw, true, u_next, use_exact_tw, &arrow_pts[i]);
                    this->ScanArrowTableRaw(arrow_indices[i], v, tran_time, min_tw, true, v_next, use_exact_tw, &arrow_pts[i]);
                }
                break;
        }
    }
    unordered_set<u_int64_t> u_next_set, v_next_set;    
    // for(auto &a: u_next){
    //     u_next_set.insert(a);
    // }
    for(auto &a: v_next){
        v_next_set.insert(a);
    }
    vector<u_int64_t> w_vec(v_next_set.begin(), v_next_set.end());
    int intersection_count = 0;

    // for each v_next, find w_prev and do intersection with u_next
    #pragma omp parallel
    {
    #pragma omp taskloop shared(bins, tran_time, min_tw_graph, u_next) firstprivate(intersection_count) \
        grainsize(16)
        for(auto j = 0; j < w_vec.size(); j++){
            auto w = w_vec[j];
            if (w == u)     continue; // This skips scatter-gather from & to same account
            unordered_set<u_int64_t> tmp;

            this->IntersectGraph(w, tran_time, min_tw_graph, false, u_next, tmp);
            if(num_tables != 0){
                vector<u_int64_t> w_prev_l = {};
                switch (this->graph_config.run_mode) {
                    case RunMode::GRPC_ASYNC:
                        this->IntersectArrowTableGRPC(arrow_indices, w, tran_time, min_tw, false, u_next, tmp);
                        // this->ScanArrowTableGRPC(arrow_indices, w, tran_time, min_tw, false, w_prev_l);
                        // for(auto &a: w_prev_l){
                        //     for(auto &b: u_next){
                        //         if(b == a){
                        //             #pragma omp critical
                        //             {
                        //                 tmp.insert(b);
                        //             }
                        //         }
                        //     }
                        // }
                        break;
                    case RunMode::GRPC_SYNC:
                        for(int i = 0; i < num_tables; i++){
                            use_exact_tw = (i == 0 || i == arrow_indices.size()-1);
                            this->ScanArrowTableGRPC(arrow_indices[i], w, tran_time, min_tw, false, w_prev_l, use_exact_tw);
                            for(auto &a: w_prev_l){
                                for(auto &b: u_next){
                                    if(b == a){
                                        #pragma omp critical
                                        {
                                            tmp.insert(b);
                                        }
                                    }
                                }
                            }
                            w_prev_l.clear();
                        }
                        break;
                    default:
                        for(int i = 0; i < num_tables; i++){
                            use_exact_tw = (i == 0 || i == arrow_indices.size()-1);
                            this->IntersectArrowTableRaw(arrow_indices[i], w, tran_time, min_tw, false, u_next, tmp, use_exact_tw, &arrow_r_pts[i]);
                        }
                        break;
                }
            }
            
            intersection_count = tmp.size();
            if(intersection_count >= 2){
                #pragma omp critical
                {
                    // cout << "U Next: \n";
                    // printSet(u_next);
                    // cout << "V Next: \n";
                    // printSet(v_next);
                    // cout << "w_prev of vertex " << w << ": ";
                    // printSet(w_prev);
                    // std::cout<< "[1] transaction: "<< u << "->" << v << " with pattern: " << u << "->"<< w <<endl;
                    bins[std::min(intersection_count, 30)]++;
                }
            }
        }
    #pragma omp taskwait
    }

    // Phase 2
    this->ScanGraph(u, tran_time, min_tw_graph, false, u_prev);
    this->ScanGraph(v, tran_time, min_tw_graph, false, v_prev);
    if(num_tables != 0){
        switch (this->graph_config.run_mode) {
            case RunMode::GRPC_ASYNC:
                this->ScanArrowTableGRPC(arrow_indices, u, tran_time, min_tw, false, u_prev);
                this->ScanArrowTableGRPC(arrow_indices, v, tran_time, min_tw, false, v_prev);
                break;
            case RunMode::GRPC_SYNC:
                for(int i = 0; i < num_tables; i++){    
                    use_exact_tw = (i == 0 || i == arrow_indices.size()-1);
                    this->ScanArrowTableGRPC(arrow_indices[i], u, tran_time, min_tw, false, u_prev, use_exact_tw);
                    this->ScanArrowTableGRPC(arrow_indices[i], v, tran_time, min_tw, false, v_prev, use_exact_tw);
                }
                break;
            default:
                for(int i = 0; i < num_tables; i++){    
                    use_exact_tw = (i == 0 || i == arrow_indices.size()-1);
                    this->ScanArrowTableRaw(arrow_indices[i], u, tran_time, min_tw, false, u_prev, use_exact_tw, &arrow_r_pts[i]);
                    this->ScanArrowTableRaw(arrow_indices[i], v, tran_time, min_tw, false, v_prev, use_exact_tw, &arrow_r_pts[i]);
                }
                break;
        }
    }
    unordered_set<u_int64_t> u_prev_set, v_prev_set;
    for(auto &a: u_prev){
        u_prev_set.insert(a);
    }
    // for(auto a: v_prev){
    //     v_prev_set.insert(a);
    // }
    w_vec.assign(u_prev_set.begin(), u_prev_set.end());

    // for each u_prev, find w_next and do intersection with v_prev
    #pragma omp parallel
    {
    #pragma omp taskloop shared(bins, tran_time, min_tw_graph, v_prev) firstprivate(intersection_count) \
        grainsize(16)
        for(auto j = 0; j < w_vec.size(); j++){
            auto w = w_vec[j];
            if (w == v)     continue; // This skips scatter-gather from & to same account 
            unordered_set<u_int64_t> tmp;

            this->IntersectGraph(w, tran_time, min_tw_graph, true, v_prev, tmp);
            if(num_tables != 0){
                vector<u_int64_t> w_next_l = {};
                switch (this->graph_config.run_mode) {
                    case RunMode::GRPC_ASYNC:
                        this->IntersectArrowTableGRPC(arrow_indices, w, tran_time, min_tw, true, v_prev, tmp);
                        // this->ScanArrowTableGRPC(arrow_indices, w, tran_time, min_tw, true, w_next_l);
                        // for(auto &a: w_next_l){
                        //     for(auto &b: v_prev){
                        //         if(b == a){
                        //             #pragma omp critical
                        //             {
                        //                 tmp.insert(b);
                        //             }
                        //         }
                        //     }
                        // }
                        break;
                    case RunMode::GRPC_SYNC:
                        for(int i = 0; i < num_tables; i++){
                            use_exact_tw = (i == 0 || i == arrow_indices.size()-1);
                            this->ScanArrowTableGRPC(arrow_indices[i], w, tran_time, min_tw, true, w_next_l, use_exact_tw);
                            for(auto &a: w_next_l){
                                for(auto &b: v_prev){
                                    if(b == a){
                                        #pragma omp critical
                                        {
                                            tmp.insert(b);
                                        }
                                    }
                                }
                            }
                            w_next_l.clear();
                        }
                        break;
                    default:
                        for(int i = 0; i < num_tables; i++){
                            use_exact_tw = (i == 0 || i == arrow_indices.size()-1);
                            this->IntersectArrowTableRaw(arrow_indices[i], w, tran_time, min_tw, true, v_prev, tmp, use_exact_tw, &arrow_pts[i]);
                        }
                        break;
                }
            }
            intersection_count = tmp.size();
            if(intersection_count >= 2){
                #pragma omp critical
                {
                    // cout << "U Prev: \n";
                    // printSet(u_prev);
                    // cout << "V Prev: \n";
                    // printSet(v_prev);
                    // cout << "w_next of vertex " << w << ": ";
                    // printSet(w_next);
                    // std::cout<< "[2] transaction: "<< u << "->" << v << " with pattern: " << w << "->"<< v <<endl;
                    bins[std::min(intersection_count, 30)]++;
                }
            }
        }
    #pragma omp taskwait
    }
}


void GraphManager::DetectScatterGatherOffline(row& transaction, long window_size, int32_t* bins)
{
    if (transaction.from == transaction.to) return;     // Skipping processing of circular transactions
    assert(bins != nullptr);
    u_int64_t u = this->unique_bank_ids[transaction.from];
    u_int64_t v = this->unique_bank_ids[transaction.to];
    int64_t tran_time = transaction.timestamp;

    // Getting arrow metadata & data raw pointers
    long min_tw = transaction.timestamp - window_size;
    bool skip_native_graph = tran_time <= this->time_last_table_update;
    long min_tw_graph = min_tw;
    vector<u_int64_t> u_prev, v_prev, w_next, u_next, v_next, w_prev;
    vector<u_int64_t> u_prev_d, v_prev_d, w_next_d, u_next_d, v_next_d, w_prev_d;

    // Find which arrow tables must be used 
    vector<u_int64_t> arrow_indices = {};
    // Use arrow if window size is greater than some time window, 24h for now
    // Find indices of suitable arrow tables
    for (int i = 0; i < this->arrow_graphs.size(); i++){
        if (min_tw <= this->time_range[i].second && tran_time > this->time_range[i].first){
            arrow_indices.push_back(i);
        }
    }
    
    bool use_exact_tw = false;
    vector<ArrowPointers> arrow_pts, arrow_r_pts;
    this->ExtractArrowData(arrow_indices, arrow_pts);
    this->ExtractArrowData(arrow_indices, arrow_r_pts, true);

    if (!arrow_indices.empty() && !skip_native_graph){
        min_tw_graph = this->time_last_table_update;
    }
    
    int num_tables = arrow_indices.size();
    
    // Phase 1
    if(!skip_native_graph){
        this->ScanGraph(u, tran_time, min_tw_graph, true, u_next);
        this->ScanGraph(v, tran_time, min_tw_graph, true, v_next);
    }

    if(!arrow_indices.empty()){
        switch (this->graph_config.run_mode) {
            case RunMode::GRPC_ASYNC:
                this->ScanArrowTableGRPC(arrow_indices, u, tran_time, min_tw, true, u_next);
                this->ScanArrowTableGRPC(arrow_indices, v, tran_time, min_tw, true, v_next);
                break;
            case RunMode::GRPC_SYNC:
                for(int i = 0; i < num_tables; i++){    
                    use_exact_tw = (i == 0 || i == arrow_indices.size()-1);
                    this->ScanArrowTableGRPC(arrow_indices[i], u, tran_time, min_tw, true, u_next, use_exact_tw);
                    this->ScanArrowTableGRPC(arrow_indices[i], v, tran_time, min_tw, true, v_next, use_exact_tw);
                }
                break;
            // In other cases the same methods are called.
            default:
                for(int i = 0; i < num_tables; i++){    
                    use_exact_tw = (i == 0 || i == arrow_indices.size()-1);
                    this->ScanArrowTableRaw(arrow_indices[i], u, tran_time, min_tw, true, u_next, use_exact_tw, &arrow_pts[i]);
                    this->ScanArrowTableRaw(arrow_indices[i], v, tran_time, min_tw, true, v_next, use_exact_tw, &arrow_pts[i]);
                }
                break;
        }
    }

    unordered_set<u_int64_t> u_next_set, v_next_set;    
    // for(auto &a: u_next){
    //     u_next_set.insert(a);
    // }
    for(auto &a: v_next){
        v_next_set.insert(a);
    }
    vector<u_int64_t> w_vec(v_next_set.begin(), v_next_set.end());
    int intersection_count = 0;

    if(u_next.size() != 0){
    // for each v_next, find w_prev and do intersection with u_next
    #pragma omp parallel
    {
    #pragma omp single nowait
    {
        // cout << "Thread count in inner algorithm:  " << omp_get_num_threads() << endl;
    #pragma omp taskloop shared(bins, tran_time, min_tw_graph, u_next) firstprivate(intersection_count, use_exact_tw) \
        grainsize(16)
        for(auto j = 0; j < w_vec.size(); j++){
            auto w = w_vec[j];
            if (w == u)     continue; // This skips scatter-gather from & to same account
            unordered_set<u_int64_t> tmp;
            if(!skip_native_graph){
                this->IntersectGraph(w, tran_time, min_tw_graph, false, u_next, tmp);
            }
            
            vector<u_int64_t> w_prev_l, t1;
            if(!arrow_indices.empty()){
                switch (this->graph_config.run_mode) {
                    case RunMode::GRPC_ASYNC:
                        this->IntersectArrowTableGRPC(arrow_indices, w, tran_time, min_tw, false, u_next, tmp);
                        // this->ScanArrowTableGRPC(arrow_indices, w, tran_time, min_tw, false, w_prev_l);
                        // for(auto &a: w_prev_l){
                        //     for(auto &b: u_next){
                        //         if(b == a){
                        //             #pragma omp critical
                        //             {
                        //                 tmp.insert(b);
                        //             }
                        //         }
                        //     }
                        // }
                        break;
                    case RunMode::GRPC_SYNC:
                        for(int i = 0; i < num_tables; i++){
                            use_exact_tw = (i == 0 || i == arrow_indices.size()-1);
                            this->ScanArrowTableGRPC(arrow_indices[i], w, tran_time, min_tw, false, w_prev_l, use_exact_tw);
                            for(auto &a: w_prev_l){
                                for(auto &b: u_next){
                                    if(b == a){
                                        #pragma omp critical
                                        {
                                            tmp.insert(b);
                                        }
                                    }
                                }
                            }
                            w_prev_l.clear();
                        }
                        break;
                    default:
                        for(int i = 0; i < num_tables; i++){
                            use_exact_tw = (i == 0 || i == arrow_indices.size()-1);
                            this->IntersectArrowTableRaw(arrow_indices[i], w, tran_time, min_tw, false, u_next, tmp, use_exact_tw, &arrow_r_pts[i]);
                        }
                        break;
                }
            }
            
            intersection_count = tmp.size();
            if(intersection_count >= 2){
                #pragma omp critical
                {
                    // cout << "U Next: \n";
                    // printSet(u_next);
                    // cout << "V Next: \n";
                    // printSet(v_next);
                    // cout << "w_prev of vertex " << w << ": ";
                    // printSet(w_prev);
                    // std::cout<< "[1] transaction: "<< u << "->" << v << " with pattern: " << u << "->"<< w <<endl;
                    bins[std::min(intersection_count, 30)]++;
                }
            }
        }
    }
    }
    }

    // Phase 2
    if(!skip_native_graph){
        this->ScanGraph(u, tran_time, min_tw_graph, false, u_prev);
        this->ScanGraph(v, tran_time, min_tw_graph, false, v_prev);
    }

    if(!arrow_indices.empty()){
        switch (this->graph_config.run_mode) {
            case RunMode::GRPC_ASYNC:
                this->ScanArrowTableGRPC(arrow_indices, u, tran_time, min_tw, false, u_prev);
                this->ScanArrowTableGRPC(arrow_indices, v, tran_time, min_tw, false, v_prev);
                break;
            case RunMode::GRPC_SYNC:
                for(int i = 0; i < num_tables; i++){    
                    use_exact_tw = (i == 0 || i == arrow_indices.size()-1);
                    this->ScanArrowTableGRPC(arrow_indices[i], u, tran_time, min_tw, false, u_prev, use_exact_tw);
                    this->ScanArrowTableGRPC(arrow_indices[i], v, tran_time, min_tw, false, v_prev, use_exact_tw);
                }
                break;
            default:
                for(int i = 0; i < num_tables; i++){    
                    use_exact_tw = (i == 0 || i == arrow_indices.size()-1);
                    this->ScanArrowTableRaw(arrow_indices[i], u, tran_time, min_tw, false, u_prev, use_exact_tw, &arrow_r_pts[i]);
                    this->ScanArrowTableRaw(arrow_indices[i], v, tran_time, min_tw, false, v_prev, use_exact_tw, &arrow_r_pts[i]);
                }
                break;
        }
    }
    unordered_set<u_int64_t> u_prev_set, v_prev_set;
    for(auto &a: u_prev){
        u_prev_set.insert(a);
    }
    // for(auto a: v_prev){
    //     v_prev_set.insert(a);
    // }
    w_vec.assign(u_prev_set.begin(), u_prev_set.end());

    if(v_prev.size() != 0){
    // for each u_prev, find w_next and do intersection with v_prev
    #pragma omp parallel
    {
    #pragma omp single
    {
    #pragma omp taskloop shared(bins, tran_time, min_tw_graph, v_prev) firstprivate(intersection_count, use_exact_tw) \
        grainsize(16)
        for(auto j = 0; j < w_vec.size(); j++){
            auto w = w_vec[j];
            if (w == v)     continue; // This skips scatter-gather from & to same account 
            unordered_set<u_int64_t> tmp;

            if (!skip_native_graph){
                this->IntersectGraph(w, tran_time, min_tw_graph, true, v_prev, tmp);
            }
            
            vector<u_int64_t> w_next_l, t3;
            if(!arrow_indices.empty()){
                switch (this->graph_config.run_mode) {
                    case RunMode::GRPC_ASYNC:
                        this->IntersectArrowTableGRPC(arrow_indices, w, tran_time, min_tw, true, v_prev, tmp);
                        // this->ScanArrowTableGRPC(arrow_indices, w, tran_time, min_tw, true, w_next_l);
                        // for(auto &a: w_next_l){
                        //     for(auto &b: v_prev){
                        //         if(b == a){
                        //             #pragma omp critical
                        //             {
                        //                 tmp.insert(b);
                        //             }
                        //         }
                        //     }
                        // }
                        break;
                    case RunMode::GRPC_SYNC:
                        for(int i = 0; i < num_tables; i++){
                            use_exact_tw = (i == 0 || i == arrow_indices.size()-1);
                            this->ScanArrowTableGRPC(arrow_indices[i], w, tran_time, min_tw, true, w_next_l, use_exact_tw);
                            for(auto &a: w_next_l){
                                for(auto &b: v_prev){
                                    if(b == a){
                                        #pragma omp critical
                                        {
                                            tmp.insert(b);
                                        }
                                    }
                                }
                            }
                            w_next_l.clear();
                        }
                        break;
                    default:
                        for(int i = 0; i < num_tables; i++){
                            use_exact_tw = (i == 0 || i == arrow_indices.size()-1);
                            this->IntersectArrowTableRaw(arrow_indices[i], w, tran_time, min_tw, true, v_prev, tmp, use_exact_tw, &arrow_pts[i]);
                        }
                        break;
                }
            }
            intersection_count = tmp.size();
            if(intersection_count >= 2){
                #pragma omp critical
                {
                    // cout << "U Prev: \n";
                    // printSet(u_prev);
                    // cout << "V Prev: \n";
                    // printSet(v_prev);
                    // cout << "w_next of vertex " << w << ": ";
                    // printSet(w_next);
                    // std::cout<< "[2] transaction: "<< u << "->" << v << " with pattern: " << w << "->"<< v <<endl;
                    bins[std::min(intersection_count, 30)]++;
                }
            }
        }
    #pragma omp taskwait
    }
    }
    }
}


// Used for real-time processing. Uses the same "active tables"
void GraphManager::DetectCycle(row& transaction, long window_size, vector<u_int64_t> path
    , int cycle_length, int* bins
    , vector<ArrowPointers> &arrow_pt
)
{
    if(path.empty()){
        if(transaction.from == transaction.to)  return; // Skipping circular transaction

        path.push_back(this->unique_bank_ids[transaction.from]);
        path.push_back(this->unique_bank_ids[transaction.to]);
    }

    assert(bins != nullptr);
    // Preparing data to use
    long min_tw = transaction.timestamp - window_size;
    long min_tw_graph = min_tw;
    vector<u_int64_t> tail_next;
    unordered_set<u_int64_t> tail_next_set;
    int64_t tran_time = transaction.timestamp;
    
    // Find which arrow tables must be used 
    vector<u_int64_t> &arrow_indices = this->active_tables;
    // Use arrow if window size is greater than some time window, 24h for now
    if (!this->active_tables.empty()){
        min_tw_graph = this->time_last_table_update;
    }

    // Algorithm starts here
    assert(path.size() > 1);
    // EC1 initialize
    int k = path.size() - 1;

    // cout << "depth " << depth << endl;
    // for (auto a: path){
    //     cout << " -> " << a;
    // }
    // cout << endl;
    u_int64_t head = path[k];
    // EC2 path extension
    if (path.size() < cycle_length){
        this->ScanGraph(head, tran_time, min_tw_graph, true, tail_next);
        bool exact_scan = true;
        if(!active_tables.empty()){
            switch (this->graph_config.run_mode) {
                case RunMode::GRPC_ASYNC:
                    this->ScanArrowTableGRPC(arrow_indices, head, tran_time, min_tw, true, tail_next);
                    break;
                case RunMode::GRPC_SYNC:
                    for(int i = 0; i < arrow_indices.size(); i++){
                        exact_scan = (i == 0 || i == arrow_indices.size()-1);
                        this->ScanArrowTableGRPC(arrow_indices[i], head, tran_time
                            , min_tw, true, tail_next, exact_scan);
                    }
                    break;
                // These modes all run the same way
                case RunMode::LOCAL_NATIVE:
                case RunMode::LOCAL_RT:
                case RunMode::REMOTE_TF:
                case RunMode::LOCAL_ARROW:
                    for(int i = 0; i < arrow_indices.size(); i++){
                        exact_scan = (i == 0 || i == arrow_indices.size()-1);
                        this->ScanArrowTableRaw(arrow_indices[i], head, tran_time
                            , min_tw, true, tail_next, exact_scan, &arrow_pt[i]);
                    }
                    break;
                default:
                    throw std::runtime_error("Invalid run mode");
            }
        }
        for(auto a: tail_next){
            tail_next_set.insert(a);
        }
        // #pragma omp parallel
        // {  
        //     #pragma omp single nowait
        //     {

        //     }
        // }
        for (auto n: tail_next){
            if(!Contains(&path[0], path.size(), n)){
                path.push_back(n);
                // cout << "Extended path with " << n << endl;    
                if(path.size() > 2){
                    this->DetectCycleRef(transaction, window_size, path, cycle_length, bins, arrow_pt);
                } else {
                    // cout << "Tran: " << path[0] << "->" << path[1] << "\n\tBefore task in depth " << path.size() << endl;
                    #pragma omp task \
                        firstprivate(path, bins, cycle_length, window_size, transaction)
                    {
                        this->DetectCycle(transaction, window_size, path, cycle_length, bins, arrow_pt);
                    }
                    // cout << "\tAfter task: " << path.size() << endl;
                    path.pop_back();
                    // cout << "\tAfter task2: " << path.size() << endl;
                }           
            }
        }
    } 
    // else {
    //     cout << "reached max cycle length, skipped extending cycle\n";
    // }
    // cout << "end of recurssion? depth: " << depth << endl;
    // for (auto a: path){
    //     cout << " -> " << a;
    // }
    // cout << endl;

    // EC3 circuit confirmation -> runs when path cannot be extended
    bool cycle_found = false;
    if(path.size() == 10){
        assert(tail_next.empty() == true);

        auto tail = path.back();
        auto first = path[0];
        this->ScanGraph(tail, tran_time, min_tw_graph, true, tail_next);
        for(auto a: tail_next){
            if (a == first){
                cycle_found = true;
                break;
            }
        }
        if(!cycle_found && !arrow_indices.empty()){
            bool exact_scan = true;
            switch (this->graph_config.run_mode) {
                case RunMode::GRPC_ASYNC:
                    this->ScanArrowTableGRPC(arrow_indices, tail, tran_time
                        , min_tw, true, tail_next);
                    for (auto a: tail_next) {
                        if(a == first){
                            cycle_found = true;
                            break;
                        }
                    }
                    break;
                case RunMode::GRPC_SYNC:
                    for (int i = 0; i < arrow_indices.size(); i++){
                        exact_scan = (i == 0 || i == arrow_indices.size()-1);
                        this->ScanArrowTableGRPC(arrow_indices[i], tail, tran_time
                            , min_tw, true, tail_next, exact_scan);
                        for(auto a: tail_next){
                            if (a == first){
                                cycle_found = true;
                                break;
                            }
                        }
                        if(cycle_found) break;
                        tail_next.clear();
                    }
                    break;
                // These modes all run the same way
                case RunMode::LOCAL_NATIVE:
                case RunMode::LOCAL_RT:
                case RunMode::REMOTE_TF:
                case RunMode::LOCAL_ARROW:
                    for (int i = 0; i < arrow_indices.size(); i++){
                        exact_scan = (i == 0 || i == arrow_indices.size()-1);
                        this->ScanArrowTableRaw(arrow_indices[i], tail, tran_time, min_tw, true, tail_next, exact_scan
                            , &arrow_pt[i]
                        );
                        for(auto a: tail_next){
                            if (a == first){
                                cycle_found = true;
                                break;
                            }
                        }
                        if(cycle_found) break;
                        tail_next.clear();
                    }
                    break;
                default:
                    throw std::runtime_error("Invalid run mode");
            }
        }
    } else {
        if (tail_next_set.count(path[0]))   cycle_found = true;
    }

    if (cycle_found) {
        #pragma omp critical
        {
            assert(path.size() < cycle_length+1);
            bins[path.size()]++;
        }
        // Debugging cycle found
        // cout << "[k = " << k << "] Cycle found: [" << path[0] << "->" <<path[1] << "] L=" << path.size()<< "\n";
        // for (auto a: path){
        //     cout << " -> " << a;
        // }
        // cout << endl;
    }
    // EC4 vertex closure
    // if (path.size() == 2) {
    //     cout << "Reached end of search condition??\n";
    //     return found_cycles.size();
    // }

    path.pop_back();
    // cout << "leaving depth " << depth << endl;
    // for (auto a: path){
    //         cout << " -> " << a;
    //     }
    //     cout << endl;
    // EC5 advance initial vertex -> NOT NEEDED
    // EC6 terminate 
}


void GraphManager::DetectCycleRef(row& transaction, long window_size, vector<u_int64_t>& path
    , int cycle_length, int* bins
    , vector<ArrowPointers> &arrow_pt
)
{
    if(path.empty()){
        if(transaction.from == transaction.to)  return; // Skipping circular transaction

        path.push_back(this->unique_bank_ids[transaction.from]);
        path.push_back(this->unique_bank_ids[transaction.to]);
    }

    assert(bins != nullptr);
    // Preparing data to use
    long min_tw = transaction.timestamp - window_size;
    long min_tw_graph = min_tw;
    vector<u_int64_t> tail_next;
    unordered_set<u_int64_t> tail_next_set;
    // cout << path.size() << endl;
    int64_t tran_time = transaction.timestamp;
    
    // Find which arrow tables must be used 
    vector<u_int64_t> &arrow_indices = this->active_tables;
    // Use arrow if window size is greater than some time window, 24h for now
    // Find indices of suitable arrow tables
    if (window_size > 24*3600){
        if (!arrow_indices.empty()){
            min_tw_graph = this->time_last_table_update;
        }
    }

    // Algorithm starts here
    assert(path.size() > 1);
    // EC1 initialize
    int k = path.size() - 1;

    // cout << "depth " << depth << endl;
    // for (auto a: path){
    //     cout << " -> " << a;
    // }
    // cout << endl;
    u_int64_t head = path[k];
    // EC2 path extension
    if (path.size() < cycle_length){
        this->ScanGraph(head, tran_time, min_tw_graph, true, tail_next);
        bool exact_scan = true;
        if(!active_tables.empty()){
            switch (this->graph_config.run_mode) {
                case RunMode::GRPC_ASYNC:
                    this->ScanArrowTableGRPC(arrow_indices, head, tran_time, min_tw, true, tail_next);
                    break;
                case RunMode::GRPC_SYNC:
                    for(int i = 0; i < arrow_indices.size(); i++){
                        exact_scan = (i == 0 || i == arrow_indices.size()-1);
                        this->ScanArrowTableGRPC(arrow_indices[i], head, tran_time
                            , min_tw, true, tail_next, exact_scan);
                    }
                    break;
                // These modes all run the same way
                case RunMode::LOCAL_NATIVE:
                case RunMode::LOCAL_RT:
                case RunMode::REMOTE_TF:
                case RunMode::LOCAL_ARROW:
                    for(int i = 0; i < arrow_indices.size(); i++){
                        exact_scan = (i == 0 || i == arrow_indices.size()-1);
                        this->ScanArrowTableRaw(arrow_indices[i], head, tran_time
                            , min_tw, true, tail_next, exact_scan, &arrow_pt[i]);
                    }
                    break;
                default:
                    throw std::runtime_error("Invalid run mode");
            }
        }
        for(auto a: tail_next){
            tail_next_set.insert(a);
        }
        for (auto n: tail_next_set){
            if(!Contains(&path[0], path.size(), n)){
                path.push_back(n);
                // cout << "Extended path with " << n << endl;    
                this->DetectCycleRef(transaction, window_size, path, cycle_length, bins, arrow_pt);
            }
        }
    } 
    // else {
    //     cout << "reached max cycle length, skipped extending cycle\n";
    // }
    // cout << "end of recurssion? depth: " << depth << endl;
    // for (auto a: path){
    //     cout << " -> " << a;
    // }
    // cout << endl;

    // EC3 circuit confirmation -> runs when path cannot be extended
    bool cycle_found = false;
    if(path.size() == 10){
        assert(tail_next.empty() == true);

        auto tail = path.back();
        auto first = path[0];
        this->ScanGraph(tail, tran_time, min_tw_graph, true, tail_next);
        for(auto a: tail_next){
            if (a == first){
                cycle_found = true;
                break;
            }
        }
        
        if(!cycle_found && !arrow_indices.empty()){
            bool exact_scan = true;
            switch (this->graph_config.run_mode) {
                case RunMode::GRPC_ASYNC:
                    this->ScanArrowTableGRPC(arrow_indices, tail, tran_time
                        , min_tw, true, tail_next);
                    for (auto a: tail_next) {
                        if(a == first){
                            cycle_found = true;
                            break;
                        }
                    }
                    break;
                case RunMode::GRPC_SYNC:
                    for (int i = 0; i < arrow_indices.size(); i++){
                        exact_scan = (i == 0 || i == arrow_indices.size()-1);
                        this->ScanArrowTableGRPC(arrow_indices[i], tail, tran_time
                            , min_tw, true, tail_next, exact_scan);
                        for(auto a: tail_next){
                            if (a == first){
                                cycle_found = true;
                                break;
                            }
                        }
                        if(cycle_found) break;
                        tail_next.clear();
                    }
                    break;
                // These modes all run the same way
                case RunMode::LOCAL_NATIVE:
                case RunMode::LOCAL_RT:
                case RunMode::REMOTE_TF:
                case RunMode::LOCAL_ARROW:
                    for (int i = 0; i < arrow_indices.size(); i++){
                        exact_scan = (i == 0 || i == arrow_indices.size()-1);
                        this->ScanArrowTableRaw(arrow_indices[i], tail, tran_time, min_tw, true, tail_next, exact_scan
                            , &arrow_pt[i]
                        );
                        for(auto a: tail_next){
                            if (a == first){
                                cycle_found = true;
                                break;
                            }
                        }
                        if(cycle_found) break;
                        tail_next.clear();
                    }
                    break;
                default:
                    throw std::runtime_error("Invalid run mode");
            }
        }
    } else {
        if (tail_next_set.count(path[0]))   cycle_found = true;
    }

    if (cycle_found) {
        #pragma omp critical
        {
            assert(path.size() < cycle_length+1);
            bins[path.size()]++;
        }
        // Debugging cycle found
        // cout << "[k = " << k << "] Cycle found: [" << path[0] << "->" <<path[1] << "] L=" << path.size()<< "\n";
        // for (auto a: path){
        //     cout << " -> " << a;
        // }
        // cout << endl;
    }
    // EC4 vertex closure
    // if (path.size() == 2) {
    //     cout << "Reached end of search condition??\n";
    //     return found_cycles.size();
    // }

    path.pop_back();
    // cout << "leaving depth " << depth << endl;
    // for (auto a: path){
    //         cout << " -> " << a;
    //     }
    //     cout << endl;
    // EC5 advance initial vertex -> NOT NEEDED
    // EC6 terminate 
}


void GraphManager::DetectCycleOffline(row& transaction, long window_size, vector<u_int64_t> path
    , int cycle_length, int* bins
    , vector<u_int64_t> arrow_indices
    , vector<ArrowPointers> arrow_pt
)
{
    long min_tw = transaction.timestamp - window_size;
    int64_t tran_time = transaction.timestamp;
    if(path.empty()){
        if(transaction.from == transaction.to)  return; // Skipping circular transaction

        path.push_back(this->unique_bank_ids[transaction.from]);
        path.push_back(this->unique_bank_ids[transaction.to]);
        assert(arrow_indices.empty());
        for (int i = 0; i < this->arrow_graphs.size(); i++){
            if (min_tw <= this->time_range[i].second && tran_time > this->time_range[i].first){
                arrow_indices.push_back(i);
            }
        }
        this->ExtractArrowData(arrow_indices, arrow_pt);
        // cout << "Length arrow pointers: " << arrow_pt.size() << endl;
    }

    assert(bins != nullptr);
    // Preparing data to use
    long min_tw_graph = min_tw;
    vector<u_int64_t> tail_next;
    unordered_set<u_int64_t> tail_next_set;
    // cout << path.size() << endl;
    
    bool skip_native_graph = tran_time <= this->time_last_table_update;

    if (!arrow_indices.empty()){
        min_tw_graph = this->time_last_table_update;
    }

    bool exact_scan = true;

    // Algorithm starts here
    assert(path.size() > 1);
    // EC1 initialize
    int k = path.size() - 1;

    // cout << "depth " << depth << endl;
    // for (auto a: path){
    //     cout << " -> " << a;
    // }
    // cout << endl;
    u_int64_t head = path[k];
    // EC2 path extension
    if (path.size() < cycle_length){
        if (!skip_native_graph)     
            this->ScanGraph(head, tran_time, min_tw_graph, true, tail_next);
        
        if(!arrow_indices.empty()){
            switch (this->graph_config.run_mode) {
                case RunMode::GRPC_ASYNC:
                    this->ScanArrowTableGRPC(arrow_indices, head, tran_time, min_tw, true, tail_next);
                    break;
                case RunMode::GRPC_SYNC:
                    for(int i = 0; i < arrow_indices.size(); i++){
                        exact_scan = (i == 0 || i == arrow_indices.size()-1);
                        this->ScanArrowTableGRPC(arrow_indices[i], head, tran_time
                            , min_tw, true, tail_next, exact_scan);
                    }
                    break;
                // These modes all run the same way
                case RunMode::LOCAL_NATIVE:
                case RunMode::LOCAL_RT:
                case RunMode::REMOTE_TF:
                case RunMode::LOCAL_ARROW:
                    for(int i = 0; i < arrow_indices.size(); i++){
                        exact_scan = (i == 0 || i == arrow_indices.size()-1);
                        this->ScanArrowTableRaw(arrow_indices[i], head, tran_time
                            , min_tw, true, tail_next, exact_scan, &arrow_pt[i]);
                    }
                    break;
                default:
                    throw std::runtime_error("Invalid run mode");
            }
        }
        
        for(auto a: tail_next){
            tail_next_set.insert(a);
        }

        // #pragma omp parallel
        // {  
        //     #pragma omp single nowait
        //     {

        //     }
        // }
        for (auto n: tail_next_set){
            if(!Contains(&path[0], path.size(), n)){
                path.push_back(n);
                // cout << "Extended path with " << n << endl;    
                if(path.size() > 2){
                    this->DetectCycleRefOffline(transaction, window_size, path, cycle_length, bins
                        , &arrow_indices, &arrow_pt
                    );
                } else {
                    // cout << "Tran: " << path[0] << "->" << path[1] << "\n\tBefore task in depth " << path.size() << endl;
                    #pragma omp task \
                        shared(bins, cycle_length, window_size, transaction) \
                        firstprivate(path, arrow_indices, arrow_pt)
                    {
                        this->DetectCycleOffline(transaction, window_size, path, cycle_length, bins
                            , arrow_indices, arrow_pt
                        );
                    }
                    path.pop_back();
                }           
            }
        }
    } 
    // else {
    //     cout << "reached max cycle length, skipped extending cycle\n";
    // }

    // EC3 circuit confirmation -> runs when path cannot be extended
    bool cycle_found = false;
    if(path.size() == 10){
        assert(tail_next.empty() == true);

        auto tail = path.back();
        auto first = path[0];
        if (!skip_native_graph){
            this->ScanGraph(tail, tran_time, min_tw_graph, true, tail_next);
            for(auto a: tail_next){
                if (a == first){
                    cycle_found = true;
                    break;
                }
            }
            tail_next.clear();
        }
        if (!cycle_found && !arrow_indices.empty()){
            switch (this->graph_config.run_mode) {
                case RunMode::GRPC_ASYNC:
                    this->ScanArrowTableGRPC(arrow_indices, tail, tran_time
                        , min_tw, true, tail_next);
                    for (auto a: tail_next) {
                        if(a == first){
                            cycle_found = true;
                            break;
                        }
                    }
                    break;
                case RunMode::GRPC_SYNC:
                    for (int i = 0; i < arrow_indices.size(); i++){
                        exact_scan = (i == 0 || i == arrow_indices.size()-1);
                        this->ScanArrowTableGRPC(arrow_indices[i], tail, tran_time
                            , min_tw, true, tail_next, exact_scan);
                        for(auto a: tail_next){
                            if (a == first){
                                cycle_found = true;
                                break;
                            }
                        }
                        if(cycle_found) break;
                        tail_next.clear();
                    }
                    break;
                // These modes all run the same way
                case RunMode::LOCAL_NATIVE:
                case RunMode::LOCAL_RT:
                case RunMode::REMOTE_TF:
                case RunMode::LOCAL_ARROW:
                    for (int i = 0; i < arrow_indices.size(); i++){
                        exact_scan = (i == 0 || i == arrow_indices.size()-1);
                        this->ScanArrowTableRaw(arrow_indices[i], tail, tran_time, min_tw, true, tail_next, exact_scan
                            , &arrow_pt[i]
                        );
                        for(auto a: tail_next){
                            if (a == first){
                                cycle_found = true;
                                break;
                            }
                        }
                        if(cycle_found) break;
                        tail_next.clear();
                    }
                    break;
                default:
                    throw std::runtime_error("Invalid run mode");
            }
        }
    } else {
        if (tail_next_set.count(path[0]))   cycle_found = true;
    }

    if (cycle_found) {
        #pragma omp critical
        {
            assert(path.size() < cycle_length+1);
            bins[path.size()]++;
        }
        // Debugging cycle found
        // cout << "[k = " << k << "] Cycle found: [" << path[0] << "->" <<path[1] << "] L=" << path.size()<< "\n";
        // for (auto a: path){
        //     cout << " -> " << a;
        // }
        // cout << endl;
    }
    // EC4 vertex closure
    // if (path.size() == 2) {
    //     cout << "Reached end of search condition??\n";
    //     return found_cycles.size();
    // }

    path.pop_back();
    // cout << "leaving depth " << depth << endl;
    // for (auto a: path){
    //         cout << " -> " << a;
    //     }
    //     cout << endl;
    // EC5 advance initial vertex -> NOT NEEDED
    // EC6 terminate 
}


void GraphManager::DetectCycleRefOffline(row& transaction, long window_size, vector<u_int64_t>& path
    , int cycle_length, int* bins
    , vector<u_int64_t> *arrow_indices
    , vector<ArrowPointers> *arrow_pt
)
{
    long min_tw = transaction.timestamp - window_size;
    int64_t tran_time = transaction.timestamp;
    if(path.empty()){
        if(transaction.from == transaction.to)  return; // Skipping circular transaction

        path.push_back(this->unique_bank_ids[transaction.from]);
        path.push_back(this->unique_bank_ids[transaction.to]);
        assert(arrow_indices->empty());
        for (int i = 0; i < this->arrow_graphs.size(); i++){
            if (min_tw <= this->time_range[i].second && tran_time > this->time_range[i].first){
                arrow_indices->push_back(i);
            }
        }
        this->ExtractArrowData(*arrow_indices, *arrow_pt);
        // cout << "Length arrow pointers: " << arrow_pt->size() << endl;
    }

    assert(bins != nullptr);
    // Preparing data to use
    long min_tw_graph = min_tw;
    vector<u_int64_t> tail_next;
    unordered_set<u_int64_t> tail_next_set;
    // cout << path.size() << endl;
    
    bool skip_native_graph = tran_time <= this->time_last_table_update;

    if (!arrow_indices->empty()){
        min_tw_graph = this->time_last_table_update;
    }
    bool exact_scan = true;

    // Algorithm starts here
    assert(path.size() > 1);
    // EC1 initialize
    int k = path.size() - 1;

    // cout << "depth " << depth << endl;
    // for (auto a: path){
    //     cout << " -> " << a;
    // }
    // cout << endl;
    u_int64_t head = path[k];
    // EC2 path extension
    if (path.size() < cycle_length){
        if (!skip_native_graph)
            this->ScanGraph(head, tran_time, min_tw_graph, true, tail_next);
        if(!arrow_indices->empty()){
            switch (this->graph_config.run_mode) {
                case RunMode::GRPC_ASYNC:
                    this->ScanArrowTableGRPC(*arrow_indices, head, tran_time
                        , min_tw, true, tail_next);
                    break;
                case RunMode::GRPC_SYNC:
                    for(int i = 0; i < arrow_indices->size(); i++){
                        exact_scan = (i == 0 || i == arrow_indices->size()-1);
                        this->ScanArrowTableGRPC(arrow_indices->at(i), head, tran_time
                            , min_tw, true, tail_next, exact_scan);
                    }
                    break;
                // These modes all run the same way
                case RunMode::LOCAL_NATIVE:
                case RunMode::LOCAL_RT:
                case RunMode::REMOTE_TF:
                case RunMode::LOCAL_ARROW:
                    for(int i = 0; i < arrow_indices->size(); i++){
                        exact_scan = (i == 0 || i == arrow_indices->size()-1);
                        this->ScanArrowTableRaw(arrow_indices->at(i), head, tran_time
                            , min_tw, true, tail_next, exact_scan, &arrow_pt->at(i));
                    }
                    break;
                default:
                    throw std::runtime_error("Invalid run mode");

            }
        }
        for(auto a: tail_next){
            tail_next_set.insert(a);
        }
        for (auto n: tail_next_set){
            if(!Contains(&path[0], path.size(), n)){
                path.push_back(n);
                // cout << "Extended path with " << n << endl;    
                this->DetectCycleRefOffline(transaction, window_size, path, cycle_length, bins,
                    arrow_indices, arrow_pt
                );
            }
        }
    } 
    // else {
    //     cout << "reached max cycle length, skipped extending cycle\n";
    // }

    // EC3 circuit confirmation -> runs when path cannot be extended
    bool cycle_found = false;
    if(path.size() == 10){
        assert(tail_next.empty() == true);

        auto tail = path.back();
        auto first = path[0];

        if(!skip_native_graph){
            this->ScanGraph(tail, tran_time, min_tw_graph, true, tail_next);
            for(auto a: tail_next){
                if (a == first){
                    cycle_found = true;
                    break;
                }
            }
            tail_next.clear();
        }
        if(!cycle_found && !arrow_indices->empty()){
            switch (this->graph_config.run_mode) {
                case RunMode::GRPC_ASYNC:
                    this->ScanArrowTableGRPC(*arrow_indices, tail, tran_time
                        , min_tw, true, tail_next);
                    for (auto a: tail_next) {
                        if(a == first){
                            cycle_found = true;
                            break;
                        }
                    }
                    break;
                case RunMode::GRPC_SYNC:
                    for (int i = 0; i < arrow_indices->size(); i++){
                        exact_scan = (i == 0 || i == arrow_indices->size()-1);
                        this->ScanArrowTableGRPC(arrow_indices->at(i), tail, tran_time
                            , min_tw, true, tail_next, exact_scan);
                        for(auto a: tail_next){
                            if (a == first){
                                cycle_found = true;
                                break;
                            }
                        }
                        if(cycle_found) break;
                        tail_next.clear();
                    }
                    break;
            // These modes all run the same way
            case RunMode::LOCAL_NATIVE:
            case RunMode::LOCAL_RT:
            case RunMode::REMOTE_TF:
                case RunMode::LOCAL_ARROW:
                    for (int i = 0; i < arrow_indices->size(); i++){
                        exact_scan = (i == 0 || i == arrow_indices->size()-1);
                        this->ScanArrowTableRaw(arrow_indices->at(i), tail, tran_time, min_tw, true, tail_next, exact_scan
                            , &arrow_pt->at(i)
                        );
                        for(auto a: tail_next){
                            if (a == first){
                                cycle_found = true;
                                break;
                            }
                        }
                        if(cycle_found) break;
                        tail_next.clear();
                    }
                    break;
                default:
                    throw std::runtime_error("Invalid run mode");
            }
        }
    } else {
        if (tail_next_set.count(path[0]))   cycle_found = true;
    }

    if (cycle_found) {
        #pragma omp critical
        {
            assert(path.size() < cycle_length+1);
            bins[path.size()]++;
        }
        // Debugging cycle found
        // cout << "[k = " << k << "] Cycle found: [" << path[0] << "->" <<path[1] << "] L=" << path.size()<< "\n";
        // for (auto a: path){
        //     cout << " -> " << a;
        // }
        // cout << endl;
    }
    // EC4 vertex closure
    // if (path.size() == 2) {
    //     cout << "Reached end of search condition??\n";
    //     return found_cycles.size();
    // }

    path.pop_back();
    // cout << "leaving depth " << depth << endl;
    // for (auto a: path){
    //         cout << " -> " << a;
    //     }
    //     cout << endl;
    // EC5 advance initial vertex -> NOT NEEDED


    // EC6 terminate 

}

void GraphManager::ScanGraph(u_int64_t vertex, int64_t trans_time
    // , long min_time, bool find_next, unordered_set<u_int64_t>& result)
    , long min_time, bool find_next, vector<u_int64_t>& result)
{
    if(find_next){ // Normal graph
        for(auto& targets_kv: this->graph[vertex]){
            for(auto& it: targets_kv.second){
                // No need to check for "future" transactions? ONLY IF the results differ
                // NOTE: THE RESULTS DO DIFFER!!!
                // if (it > trans_time) continue; // transaction newer, but arrived in batch
                if (it >= min_time && it <= trans_time){
                    // #pragma omp critical
                    // {
                        // result.insert(targets_kv.first);
                        // if(targets_kv.first != vertex){   // filters circular transactions
                            result.push_back(targets_kv.first);
                        // }
                    // }
                    break;
                }
            } 
        }
    } else { // Reverse graph
        for(auto& sources_kv: this->r_graph[vertex]){
            for(auto& it : sources_kv.second){
                // No need to check for "future" transactions? ONLY IF the results differ
                // NOTE: THE RESULTS DO DIFFER!!!
                // if (it > trans_time) continue; // transaction newer, but arrived in batch
                if (it >= min_time && it <= trans_time){
                    // #pragma omp critical
                    // {
                        // result.insert(sources_kv.first);
                        // if(sources_kv.first != vertex) {   // filters circular transactions
                            result.push_back(sources_kv.first);
                        // }
                    // }
                    break;
                }
            }
        }
    }
}

void GraphManager::ScanArrowTable(u_int64_t index, u_int64_t vertex, int64_t trans_time
    // , long min_time, bool find_next, unordered_set<u_int64_t>& result)
    , long min_time, bool find_next, vector<u_int64_t>& result
    , bool exact_time_window
)
{
    if(find_next){ // Normal graph
        auto target_list = static_pointer_cast<arrow::ListArray>(
            this->arrow_graphs[index]->column(0)->chunk(0)).get();
        const u_int64_t* target_base = static_pointer_cast<arrow::UInt64Array>(
            target_list->values())->raw_values();
        if(this->graph_config.run_mode == RunMode::REMOTE_TF)
            target_base = this->remote_targets[index];
                
        auto target_raw_offset = target_list->raw_value_offsets();

        // const u_int64_t* targets = target_base + target_list->value_offset(vertex);
        const u_int64_t* targets = target_base + target_raw_offset[vertex];

        // auto target_size = target_list->value_offset(vertex+1) - target_list->value_offset(vertex);
        int64_t target_size =  target_raw_offset[vertex+1] - target_raw_offset[vertex];
        
        if(exact_time_window){
            auto time_outer_list = static_pointer_cast<arrow::ListArray>(
                this->arrow_graphs[index]->column(1)->chunk(0)).get();
            auto time_inner_list = static_pointer_cast<arrow::ListArray>(time_outer_list->values()).get();
            const int64_t* time_base = static_pointer_cast<arrow::Int64Array>(
                time_inner_list->values())->raw_values();

            auto time_raw_offset_outer = time_outer_list->raw_value_offsets();
            auto time_raw_offset_inner = time_inner_list->raw_value_offsets();

            // Place holder to switch to remote arrays instead of locals
            if(this->graph_config.run_mode == RunMode::REMOTE_TF){
                // target_base = this->remote_targets[index];
                time_base = this->remote_t_times[index];
            }

            // auto time_list_offset = time_outer_list->value_offset(vertex);
            auto time_list_offset = time_raw_offset_outer[vertex];
            bool mask[target_size];
            for(int i = 0; i < target_size; i++){
                // if(result.count(targets[i]))    continue;
                mask[i] = false;
                auto ind = i + time_list_offset;
                // auto t_list_size = time_inner_list->value_offset(index+1)- time_inner_list->value_offset(index);
                // auto times = time_base + time_inner_list->value_offset(index);
                auto t_list_size = time_raw_offset_inner[ind+1]- time_raw_offset_inner[ind];
                auto times = time_base + time_raw_offset_inner[ind];
                for (auto j = 0; j < t_list_size; j++) {
                    if (times[j] > trans_time) break;
                    if (min_time <= times[j]){
                        // #pragma omp critical
                        // {
                            // result.insert(targets[i]);
                            // result.push_back(targets[i]);
                        // }
                        mask[i] = true;
                        break;
                    }
                }          
            }
            for(int i = 0; i < target_size; i++){
                if(mask[i]){
                    // if(targets[i] != vertex){   // filters circular transactions
                        result.push_back(targets[i]);
                    // }
                }
            }
        } else {
            for(int i = 0; i < target_size; i++){
                result.push_back(targets[i]);
            }
        }

    } else { // Reverse graph
        auto source_list = static_pointer_cast<arrow::ListArray>(
            this->arrow_r_graphs[index]->column(0)->chunk(0));
        const u_int64_t* source_base = static_pointer_cast<arrow::UInt64Array>(
            source_list->values())->raw_values();
        if(this->graph_config.run_mode == RunMode::REMOTE_TF)
            source_base = this->remote_sources[index];
        
        auto source_raw_offset = source_list->raw_value_offsets();

        // const u_int64_t* sources = source_base + source_list->value_offset(vertex);
        const u_int64_t* sources = source_base + source_raw_offset[vertex];
        
        // auto source_size = source_list->value_offset(vertex+1) - source_list->value_offset(vertex);
        auto source_size = source_raw_offset[vertex+1] - source_raw_offset[vertex];

        if(exact_time_window){
            auto time_outer_list = static_pointer_cast<arrow::ListArray>(
                this->arrow_r_graphs[index]->column(1)->chunk(0));
            auto time_inner_list = static_pointer_cast<arrow::ListArray>(time_outer_list->values());
            const int64_t* time_base = static_pointer_cast<arrow::Int64Array>(
                time_inner_list->values())->raw_values();
        
            auto time_raw_offset_outer = time_outer_list->raw_value_offsets();
            auto time_raw_offset_inner = time_inner_list->raw_value_offsets();
            
            // Placeholder
            if(this->graph_config.run_mode == RunMode::REMOTE_TF){
                // source_base = this->remote_sources[index];
                time_base = this->remote_s_times[index];
            }

            // auto time_list_offset = time_outer_list->value_offset(vertex);
            auto time_list_offset = time_raw_offset_outer[vertex];
            bool mask[source_size];
            for(int i = 0; i < source_size; i++){
                // if(result.count(sources[i]))    continue;
                mask[i] = false;
                auto ind = i + time_list_offset;
                // auto t_list_size = time_inner_list->value_offset(index+1) - time_inner_list->value_offset(index);
                // auto times = time_base + time_inner_list->value_offset(index);
                auto t_list_size = time_raw_offset_inner[ind+1] - time_raw_offset_inner[ind];
                auto times = time_base + time_raw_offset_inner[ind];
                for (auto j = 0; j < t_list_size; j++){
                    if (times[j] > trans_time)  break;
                    if (min_time <= times[j] ){
                        // #pragma omp critical
                        // {
                            // result.insert(sources[i]);
                            // result.push_back(sources[i]);
                        // }
                        mask[i] = true;
                        break;
                    }
                }
            }
            for(int i = 0; i< source_size; i++){
                if(mask[i]){
                    // if(sources[i] != vertex){   // filters circular transactions
                        result.push_back(sources[i]);
                    // }
                }
            }
        } else {
            for(int i = 0; i < source_size; i++){
                result.push_back(sources[i]);
            }
        }
    }
}


/* 
    This should replace all instances of "ScanArrowTable" for least program overhead
    This makes use of raw arrow pointers for accessing table data & metadata.
    It significantly reduces shared_ptr & staic_pointer_cast overhead in CE.
*/
void GraphManager::ScanArrowTableRaw(u_int64_t index, u_int64_t vertex, int64_t trans_time
    , long min_time, bool find_next, vector<u_int64_t>& result
    , bool exact_time_window
    , ArrowPointers *arrow_pt
)
{
    if(find_next){ // Normal graph
        const u_int64_t* target_base = arrow_pt->vertices;
        if(this->graph_config.run_mode == RunMode::REMOTE_TF)
            target_base = this->remote_targets[index];
                
        auto target_raw_offset = arrow_pt->vertex_offsets;

        const u_int64_t* targets = target_base + target_raw_offset[vertex];
        int64_t target_size =  target_raw_offset[vertex+1] - target_raw_offset[vertex];
        
        if(exact_time_window){
            const int64_t *time_base = arrow_pt->times;
            auto time_raw_offset_outer = arrow_pt->time_offsets_out;
            auto time_raw_offset_inner = arrow_pt->time_offsets_in;

            if(this->graph_config.run_mode == RunMode::REMOTE_TF)
                time_base = this->remote_t_times[index];

            auto time_list_offset = time_raw_offset_outer[vertex];
            bool mask[target_size];
            // cout << "\n\nLocal vertex " << vertex << " in table " << index << endl;
            for(int i = 0; i < target_size; i++){
                mask[i] = false;
                auto ind = i + time_list_offset;
                auto t_list_size = time_raw_offset_inner[ind+1]- time_raw_offset_inner[ind];
                auto times = time_base + time_raw_offset_inner[ind];
                // cout << "\t" << targets[i];
                for (auto j = 0; j < t_list_size; j++) {
                    // cout << "\t" << times[j];
                    if (times[j] > trans_time) break;
                    // if (times[j] > trans_time) continue;
                    if (min_time <= times[j]){
                        mask[i] = true;
                        break;
                    }
                }    
                // cout << endl;      
            }
            // cout << "\n\tLocal vertices added: ";
            for(int i = 0; i < target_size; i++){
                if(mask[i]){
                    // cout << "\t" << targets[i];
                    result.push_back(targets[i]);
                }
            }
            // cout << endl;
        } else {
            // cout << "\n\t[*]Local vertex " << vertex << " in table " << index << endl;
            for(int i = 0; i < target_size; i++){
                // cout << "\t" << targets[i];
                result.push_back(targets[i]);
            }
            // cout << endl;
        }

    } else { // Reverse graph
        auto source_list = static_pointer_cast<arrow::ListArray>(
            this->arrow_r_graphs[index]->column(0)->chunk(0));
        const u_int64_t* source_base = arrow_pt->vertices;
        if(this->graph_config.run_mode == RunMode::REMOTE_TF)
            source_base = this->remote_sources[index];
        
        auto source_raw_offset = arrow_pt->vertex_offsets;

        const u_int64_t* sources = source_base + source_raw_offset[vertex];
        auto source_size = source_raw_offset[vertex+1] - source_raw_offset[vertex];

        if(exact_time_window){
            const int64_t* time_base = arrow_pt->times;
            auto time_raw_offset_outer = arrow_pt->time_offsets_out;
            auto time_raw_offset_inner = arrow_pt->time_offsets_in;
            
            if(this->graph_config.run_mode == RunMode::REMOTE_TF)
                time_base = this->remote_s_times[index];

            auto time_list_offset = time_raw_offset_outer[vertex];
            bool mask[source_size];
            // cout << "\n(r) Local vertex " << vertex << " in table " << index << endl;
            for(int i = 0; i < source_size; i++){
                // cout << "\t" << sources[i];
                mask[i] = false;
                auto ind = i + time_list_offset;
                auto t_list_size = time_raw_offset_inner[ind+1] - time_raw_offset_inner[ind];
                auto times = time_base + time_raw_offset_inner[ind];
                for (auto j = 0; j < t_list_size; j++){
                    // cout << "\t" << times[j];
                    if (times[j] > trans_time)  break;
                    // if (times[j] > trans_time)  continue;
                    if (min_time <= times[j] ){
                        mask[i] = true;
                        break;
                    }
                }
            }
            for(int i = 0; i< source_size; i++){
                if(mask[i]){
                    result.push_back(sources[i]);
                }
            }
        } else {
            // cout << "\n\t[*]Local vertex " << vertex << " in table " << index << endl;
            for(int i = 0; i < source_size; i++){
                // cout << "\t" << sources[i];
                result.push_back(sources[i]);
            }
        }
    }
}

// Old version, using only sync api w/ 1 or multiple channels
void GraphManager::ScanArrowTableGRPC(u_int64_t index, u_int64_t vertex, int64_t trans_time
    , long min_time, bool find_next, vector<u_int64_t>& result, bool exact_time_window
)
{
    CustomCache *a_cache, *a_cache_s;
    if(find_next){
        a_cache = &this->caches[index];
        a_cache_s = &this->caches_s[index];
    } else {
        a_cache = &this->r_caches[index];
        a_cache_s = &this->r_caches_s[index];
    }
    // 1- Try to read data from cache (Need TWO Read verion for exact & approximate reading)
    vector<u_int64_t> temp_read_res = vector<u_int64_t>();
    vector<vector<int64_t>> temp_times = vector<vector<int64_t>>();
    bool cache_hit = false;
    int cacheline_size;
    int channel_id = omp_get_thread_num() % this->private_clients.size();
    // 2- Check if you want exact or approximate reading
    if(exact_time_window){
        if(this->graph_config.use_cache){
            cache_hit = a_cache->Read(vertex, temp_read_res, temp_times);
            // 3- if cache miss, request data from gRPC
            if (!cache_hit){
                this->cache_miss++;
                // 4- Request data from gRPC & write data into cache    
                this->private_clients[channel_id]->Get(index, vertex, find_next, temp_read_res, temp_times, cacheline_size);
        
                // a_cache->Write(vertex, temp_read_res, temp_times, cacheline_size);
                a_cache->Write(vertex, temp_read_res, temp_times);
            } else {
                this->cache_hit++;
            }
        } else {
            this->private_clients[channel_id]->Get(index, vertex, find_next, temp_read_res, temp_times, cacheline_size);
        }
        // 5- Process and append results
        for(int i = 0; i < temp_read_res.size(); i++){
            // cout << "\t" << temp_read_res[i];
            for(auto &t: temp_times[i]){
                if(t > trans_time)  break;
                if(min_time <= t) {
                    // cout << "\n\tadded vertics from grpc: " << temp_read_res[i];
                    result.push_back(temp_read_res[i]);
                    break;
                }
            }
            // cout << endl;
        }

    } else {
        if(this->graph_config.use_cache){
            cache_hit = a_cache_s->Read(vertex, temp_read_res);
            // 3- if cache miss, request data from gRPC
            if (!cache_hit){
                this->cache_miss++;
                // 4- Request data from gRPC & write data into cache
                this->private_clients[channel_id]->GetFast(index, vertex, find_next, temp_read_res);
                
                a_cache_s->Write(vertex, temp_read_res);
            } else {
                this->cache_hit++;
            }            
        } else {
            this->private_clients[channel_id]->GetFast(index, vertex, find_next, temp_read_res);
        }
        // 5- Process and append results    
        for(auto &v: temp_read_res){
            result.push_back(v);
        }
    }
}

// Main method for using async api
void GraphManager::ScanArrowTableGRPC(vector<u_int64_t>& indices, u_int64_t vertex, int64_t trans_time
    , long min_time, bool find_next, vector<u_int64_t>& result
)
{  
    vector<CustomCache> *caches_ref;
    vector<CustomCache> *caches_s_ref;
    if(find_next){
        caches_ref = &this->caches;
        caches_s_ref = &this->caches_s;
    } else {
        caches_ref = &this->r_caches;
        caches_s_ref = &this->r_caches_s;
    }
    bool use_exact_tw = true;
    vector<bool> cache_mask = vector<bool>(indices.size());
    vector<bool> use_small_cache = vector<bool>(indices.size());
    vector<u_int64_t> temp_read_res = vector<u_int64_t>();
    vector<vector<int64_t>> temp_times = vector<vector<int64_t>>();
    bool cache_hit = false;

    if(this->graph_config.use_cache){
        // Tries to read from cache of all tables before making a dozen async calls
        for(int i = 0; i < indices.size(); i++){
            use_exact_tw = (i == 0 || i == indices.size()-1);
            if(use_exact_tw){
                use_small_cache[i] = false;
                cache_hit = caches_ref->at(indices[i]).Read(vertex, temp_read_res, temp_times);
                if(cache_hit){
                    this->cache_hit++;
                    cache_mask[i] = true;
                    for(int j = 0; j < temp_read_res.size(); j++){
                        // cout << "\t" << temp_read_res[i];
                        for(auto &t: temp_times[j]){
                            if(t > trans_time)  break;
                            if(min_time <= t) {
                                // cout << "\n\tadded vertics from cache in grpc: " << temp_read_res[i];
                                result.push_back(temp_read_res[j]);
                                break;
                            }
                        }
                        // cout << endl;
                    }                
                    temp_read_res.clear();
                    temp_times.clear();
                } else {
                    this->cache_miss++;
                    cache_mask[i] = false;
                }
            } else {
                use_small_cache[i] = true;
                cache_hit = caches_s_ref->at(indices[i]).Read(vertex, temp_read_res);
                if(cache_hit){
                    this->cache_hit++;
                    cache_mask[i] = true;
                    for(auto &a: temp_read_res){
                        // cout << "\n\tadded vertics from cache in grpc: " << temp_read_res[i];
                        result.push_back(a);
                    }
                    temp_read_res.clear();
                } else {
                    this->cache_miss++;
                    cache_mask[i] = false;
                }
            }
        }
    }
    
    temp_read_res.clear();
    temp_times.clear();
    vector<int> return_indices;
   
    this->client->GetAsync(indices, vertex, trans_time, min_time, find_next
        , this->graph_config.use_cache, cache_mask, use_small_cache, caches_ref, caches_s_ref, result);    
}

// Static method to allow gRPC service to read tables
void GraphManager::ScanSharedTableFast(u_int64_t index, u_int64_t vertex, bool find_next,
    tf_grpc_cache::CacheReplyFast* response)
{
    ArrowPointers *temp;
    if(find_next){
        temp = &raw_arrow_graphs_shared[index];
    } else {
        temp = &raw_r_arrow_graphs_shared[index];
    }
    auto num_vertices = temp->vertex_offsets[vertex+1] - temp->vertex_offsets[vertex];
    auto temp_vertices = temp->vertices + temp->vertex_offsets[vertex];

    for(auto i = 0; i < num_vertices; i++){
        response->add_vertex(temp_vertices[i]);
    }

}

// Static method to allow gRPC service to read tables
void GraphManager::ScanSharedTable(u_int64_t index, u_int64_t vertex, bool find_next,
            tf_grpc_cache::CacheReply* response)
{

    ArrowPointers *temp;
    if(find_next){
        temp = &raw_arrow_graphs_shared[index];
        // cout << index << " -> forward graph " << raw_arrow_graphs_shared.data() << endl;
    } else {
        temp = &raw_r_arrow_graphs_shared[index];
        // cout << index << " -> reverse graph " << raw_r_arrow_graphs_shared.data() << endl;
    }
    // assert(vertex < 576777);
    auto num_vertices = temp->vertex_offsets[vertex+1] - temp->vertex_offsets[vertex];
    auto temp_vertices = temp->vertices + temp->vertex_offsets[vertex];

    auto temp_times = temp->times;
    auto temp_time_list_offset = temp->time_offsets_out[vertex];
    auto temp_index_inner = temp->time_offsets_in;


    for(auto i = 0; i < num_vertices; i++){
        auto entry = response->add_adjacancy_list();
        entry->set_vertex(temp_vertices[i]);
        auto times_offset = i + temp_time_list_offset;
        auto t_list_size = temp_index_inner[times_offset+1] - temp_index_inner[times_offset];
        auto times = temp_times + temp_index_inner[times_offset];
        for(auto j = 0; j < t_list_size; j++){
            entry->add_timestamp(times[j]);
        }
    }
}

// NOTE: Same performance as Scan->Intersect
// Result = intersection set, other = u_next or v_prev
void GraphManager::IntersectGraph(u_int64_t vertex, int64_t trans_time
    , long min_time, bool find_next, vector<u_int64_t>& other, unordered_set<u_int64_t>& result)
{
    if(find_next){ // Normal graph
        for(auto& targets_kv: this->graph[vertex]){
            for(auto& it: targets_kv.second){
                // No need to check for "future" transactions? ONLY IF the results differ
                // NOTE: THE RESULTS DO DIFFER!!!
                // if (it > trans_time) continue; // transaction newer, but arrived in batch
                if (it >= min_time && it <= trans_time){
                    for(auto &a: other){
                        if(a == targets_kv.first){
                            result.insert(a);
                        }   
                    }
                    break;
                }
            } 
        }
    } else { // Reverse graph
        for(auto& sources_kv: this->r_graph[vertex]){
            for(auto& it : sources_kv.second){
                // No need to check for "future" transactions? ONLY IF the results differ
                // NOTE: THE RESULTS DO DIFFER!!!
                // if (it > trans_time) continue; // transaction newer, but arrived in batch
                if (it >= min_time && it <= trans_time){
                    for(auto &a: other){
                        if(a == sources_kv.first){
                            result.insert(a);
                        }   
                    }
                    break;
                }
            }
        }
    }
}


void GraphManager::IntersectArrowTableRaw(u_int64_t index, u_int64_t vertex, int64_t trans_time
    , long min_time, bool find_next, vector<u_int64_t>& other, unordered_set<u_int64_t>& result
    , bool exact_time_window, ArrowPointers *arrow_pt)
{
    if(find_next){ // Normal graph
        const u_int64_t* target_base = arrow_pt->vertices;
        auto target_raw_offset = arrow_pt->vertex_offsets;
        
        const int64_t* time_base = arrow_pt->times;
        auto time_raw_offset_outer = arrow_pt->time_offsets_out;
        auto time_raw_offset_inner = arrow_pt->time_offsets_in;

        // Place holder to switch to remote arrays instead of locals
        if(this->graph_config.run_mode == RunMode::REMOTE_TF){
            target_base = this->remote_targets[index];
            time_base = this->remote_t_times[index];
        }
        
        const u_int64_t* targets = target_base + target_raw_offset[vertex];
        int64_t target_size =  target_raw_offset[vertex+1] - target_raw_offset[vertex];

        if(exact_time_window){
            auto time_list_offset = time_raw_offset_outer[vertex];
            bool mask[target_size];
            for(int i = 0; i < target_size; i++){
                // if(result.count(targets[i]))    continue;
                mask[i] = false;
                auto index = i + time_list_offset;
                // auto t_list_size = time_inner_list->value_offset(index+1)- time_inner_list->value_offset(index);
                // auto times = time_base + time_inner_list->value_offset(index);
                auto t_list_size = time_raw_offset_inner[index+1]- time_raw_offset_inner[index];
                auto times = time_base + time_raw_offset_inner[index];
                for (auto j = 0; j < t_list_size; j++) {
                    if (times[j] > trans_time) break;
                    if (min_time <= times[j]){
                        mask[i] = true;
                        break;
                    }
                } 
            }   
            for(int i = 0; i < target_size; i++){
                if(!mask[i])    continue;
                for(auto &a: other){
                    if(a == targets[i]){
                        result.insert(targets[i]);
                    }     
                }     
            } 
        } else {
            for(int i = 0; i < target_size; i++){
                for(auto &a: other){
                    if(a == targets[i]){
                        result.insert(targets[i]);
                    }     
                }     
            } 
        }
        

    } else { // Reverse graph
        const u_int64_t* source_base = arrow_pt->vertices;
        auto source_raw_offset = arrow_pt->vertex_offsets;

        const int64_t* time_base = arrow_pt->times;
        auto time_raw_offset_outer = arrow_pt->time_offsets_out;
        auto time_raw_offset_inner = arrow_pt->time_offsets_in;
        
        // Placeholder
        if(this->graph_config.run_mode == RunMode::REMOTE_TF){
            source_base = this->remote_sources[index];
            time_base = this->remote_s_times[index];
        }
        
        const u_int64_t* sources = source_base + source_raw_offset[vertex];
        auto source_size = source_raw_offset[vertex+1] - source_raw_offset[vertex];

        if (exact_time_window){
            auto time_list_offset = time_raw_offset_outer[vertex];
            bool mask[source_size];
            for(int i = 0; i < source_size; i++){
                // if(result.count(sources[i]))    continue;
                mask[i] = false;
                auto index = i + time_list_offset;
                // auto t_list_size = time_inner_list->value_offset(index+1) - time_inner_list->value_offset(index);
                // auto times = time_base + time_inner_list->value_offset(index);
                auto t_list_size = time_raw_offset_inner[index+1] - time_raw_offset_inner[index];
                auto times = time_base + time_raw_offset_inner[index];
                for (auto j = 0; j < t_list_size; j++){
                    if (times[j] > trans_time)  break;
                    if (min_time <= times[j] ){
                        mask[i] = true;
                        break;
                    }
                }
            }
            for(int i = 0; i< source_size; i++){
                if(!mask[i])    continue;
                for(auto &a: other){
                    if(a == sources[i]){
                        result.insert(sources[i]);
                    }     
                }           
            }
        } else {
            for(int i = 0; i< source_size; i++){
                for(auto &a: other){
                    if(a == sources[i]){
                        result.insert(sources[i]);
                    }     
                }           
            }
        }
    }
}


void GraphManager::IntersectArrowTableGRPC(vector<u_int64_t> &indices, u_int64_t vertex
    , int64_t trans_time, long min_time, bool find_next, vector<u_int64_t>& other, unordered_set<u_int64_t>& result)
{
    // Read from cache just like before
    vector<CustomCache> *caches_ref;
    vector<CustomCache> *caches_s_ref;
    if(find_next){
        caches_ref = &this->caches;
        caches_s_ref = &this->caches_s;
    } else {
        caches_ref = &this->r_caches;
        caches_s_ref = &this->r_caches_s;
    }
    bool use_exact_tw = true;
    vector<bool> cache_mask = vector<bool>(indices.size());
    vector<bool> use_small_cache = vector<bool>(indices.size());
    bool cache_hit;
    // Tries to read from cache of all tables before making a dozen async calls
    if(this->graph_config.use_cache){
        for(int i = 0; i < indices.size(); i++){
            vector<u_int64_t> temp_read_res;
            vector<vector<int64_t>> temp_times;
            use_exact_tw = (i == 0 || i == indices.size()-1);
            if(use_exact_tw){
                use_small_cache[i] = false;
                cache_hit = (*caches_ref)[indices[i]].Read(vertex, temp_read_res, temp_times);
                if(cache_hit){
                    this->cache_hit++;
                    cache_mask[i] = true;
                    for(int j = 0; j < temp_read_res.size(); j++){
                        // cout << "\t" << temp_read_res[i];
                        for(auto &t: temp_times[j]){
                            if(t > trans_time)  break;
                            if(min_time <= t) {
                                // cout << "\n\tadded vertics from cache in grpc: " << temp_read_res[i];
                                for(auto a: other){
                                    if(a == temp_read_res[j]){
                                        result.insert(a);
                                        break;
                                    }
                                }
                                break;
                            }
                        }
                        // cout << endl;
                    }                
                } else {
                    this->cache_miss++;
                    cache_mask[i] = false;
                }
            } else {
                use_small_cache[i] = true;
                cache_hit = (*caches_s_ref)[indices[i]].Read(vertex, temp_read_res);
                if(cache_hit){
                    this->cache_hit++;
                    cache_mask[i] = true;
                    for(auto &a: temp_read_res){
                        // cout << "\n\tadded vertics from cache in grpc: " << temp_read_res[i];
                        for(auto b: other){
                            if(a == b){
                                result.insert(a);
                                break;
                            }
                        }
                    }
                } else {
                    this->cache_miss++;
                    cache_mask[i] = false;
                }
            }
        }
    }
    // new "GetAsync" that updates the result and doesn't require anymore processing
    this->client->GetAsync(indices, vertex, trans_time, min_time, find_next
        , this->graph_config.use_cache, cache_mask, use_small_cache, caches_ref, caches_s_ref, other, result);    
}


// NOTE: Same performance as Scan->Intersect
// Result = intersection set, other = u_next or v_prev
void GraphManager::IntersectArrowTable(arrow::Table* table, u_int64_t index, u_int64_t vertex, int64_t trans_time
    , long min_time, bool find_next, vector<u_int64_t>& other, unordered_set<u_int64_t>& result
    , bool exact_time_window
)
{
    if(find_next){ // Normal graph
        auto target_list = static_pointer_cast<arrow::ListArray>(
            table->column(0)->chunk(0));
        const u_int64_t* target_base = static_pointer_cast<arrow::UInt64Array>(
            target_list->values())->raw_values();
                
        auto target_raw_offset = target_list->raw_value_offsets();
        
        auto time_outer_list = static_pointer_cast<arrow::ListArray>(
            table->column(1)->chunk(0));
        auto time_inner_list = static_pointer_cast<arrow::ListArray>(time_outer_list->values());
        const int64_t* time_base = static_pointer_cast<arrow::Int64Array>(
            time_inner_list->values())->raw_values();

        auto time_raw_offset_outer = time_outer_list->raw_value_offsets();
        auto time_raw_offset_inner = time_inner_list->raw_value_offsets();

        // Place holder to switch to remote arrays instead of locals
        if(this->graph_config.run_mode == RunMode::REMOTE_TF){
            target_base = this->remote_targets[index];
            time_base = this->remote_t_times[index];
        }
        
        // const u_int64_t* targets = target_base + target_list->value_offset(vertex);
        const u_int64_t* targets = target_base + target_raw_offset[vertex];

        // auto target_size = target_list->value_offset(vertex+1) - target_list->value_offset(vertex);
        int64_t target_size =  target_raw_offset[vertex+1] - target_raw_offset[vertex];
        // auto time_list_offset = time_outer_list->value_offset(vertex);
        auto time_list_offset = time_raw_offset_outer[vertex];
        bool mask[target_size];
        for(int i = 0; i < target_size; i++){
            // if(result.count(targets[i]))    continue;
            mask[i] = false;
            auto index = i + time_list_offset;
            // auto t_list_size = time_inner_list->value_offset(index+1)- time_inner_list->value_offset(index);
            // auto times = time_base + time_inner_list->value_offset(index);
            auto t_list_size = time_raw_offset_inner[index+1]- time_raw_offset_inner[index];
            auto times = time_base + time_raw_offset_inner[index];
            for (auto j = 0; j < t_list_size; j++) {
                if (times[j] > trans_time) break;
                if (min_time <= times[j]){
                    // #pragma omp critical
                    // {
                        // result.insert(targets[i]);
                        // result.push_back(targets[i]);
                    // }
                    mask[i] = true;
                    break;
                }
            }          
        }
        for(int i = 0; i < target_size; i++){
            if(!mask[i])    continue;
            for(auto &a: other){
                if(a == targets[i]){
                    result.insert(targets[i]);
                }     
            }
                
        }

    } else { // Reverse graph
        auto source_list = static_pointer_cast<arrow::ListArray>(
            table->column(0)->chunk(0));
        const u_int64_t* source_base = static_pointer_cast<arrow::UInt64Array>(
            source_list->values())->raw_values();
        
        auto source_raw_offset = source_list->raw_value_offsets();

        
        auto time_outer_list = static_pointer_cast<arrow::ListArray>(
            table->column(1)->chunk(0));
        auto time_inner_list = static_pointer_cast<arrow::ListArray>(time_outer_list->values());
        const int64_t* time_base = static_pointer_cast<arrow::Int64Array>(
            time_inner_list->values())->raw_values();
    
        auto time_raw_offset_outer = time_outer_list->raw_value_offsets();
        auto time_raw_offset_inner = time_inner_list->raw_value_offsets();
        
        // Placeholder
        if(this->graph_config.run_mode == RunMode::REMOTE_TF){
            source_base = this->remote_sources[index];
            time_base = this->remote_s_times[index];
        }
        
        // const u_int64_t* sources = source_base + source_list->value_offset(vertex);
        const u_int64_t* sources = source_base + source_raw_offset[vertex];

        // auto source_size = source_list->value_offset(vertex+1) - source_list->value_offset(vertex);
        auto source_size = source_raw_offset[vertex+1] - source_raw_offset[vertex];
        // auto time_list_offset = time_outer_list->value_offset(vertex);
        auto time_list_offset = time_raw_offset_outer[vertex];
        bool mask[source_size];
        for(int i = 0; i < source_size; i++){
            // if(result.count(sources[i]))    continue;
            mask[i] = false;
            auto index = i + time_list_offset;
            // auto t_list_size = time_inner_list->value_offset(index+1) - time_inner_list->value_offset(index);
            // auto times = time_base + time_inner_list->value_offset(index);
            auto t_list_size = time_raw_offset_inner[index+1] - time_raw_offset_inner[index];
            auto times = time_base + time_raw_offset_inner[index];
            for (auto j = 0; j < t_list_size; j++){
                if (times[j] > trans_time)  break;
                if (min_time <= times[j] ){
                    // #pragma omp critical
                    // {
                        // result.insert(sources[i]);
                        // result.push_back(sources[i]);
                    // }
                    mask[i] = true;
                    break;
                }
            }
        }
        for(int i = 0; i< source_size; i++){
            if(!mask[i])    continue;
            for(auto &a: other){
                if(a == sources[i]){
                    result.insert(sources[i]);
                }     
            }           
        }
    }
}

void GraphManager::ExtractArrowData(vector<u_int64_t> &arrow_indices, vector<ArrowPointers> &arrow_pointers
    , bool reverse_graph)
{
    std::vector<std::shared_ptr<arrow::Table>> *table;
    if(reverse_graph){
        table = &this->arrow_r_graphs;
    } else {
        table = &this->arrow_graphs;
    }
    for(auto i: arrow_indices){
        ArrowPointers temp;

        auto target_list = static_pointer_cast<arrow::ListArray>(
            (*table)[i]->column(0)->chunk(0)).get();
        temp.vertices = static_pointer_cast<arrow::UInt64Array>(
            target_list->values())->raw_values();
                
        temp.vertex_offsets = target_list->raw_value_offsets();
        
        auto time_outer_list = static_pointer_cast<arrow::ListArray>(
            (*table)[i]->column(1)->chunk(0)).get();
        auto time_inner_list = static_pointer_cast<arrow::ListArray>(time_outer_list->values()).get();
        temp.times = static_pointer_cast<arrow::Int64Array>(
            time_inner_list->values())->raw_values();

        temp.time_offsets_out = time_outer_list->raw_value_offsets();
        temp.time_offsets_in = time_inner_list->raw_value_offsets();

        if(this->graph_config.run_mode == RunMode::REMOTE_TF){
            temp.vertices = this->remote_targets[i];
            temp.times = this->remote_t_times[i];
        }
        
        arrow_pointers.push_back(std::move(temp));
    }

}

// Extracts raw Arrow table pointer from ALL present tables
// Needs to be called seperately for normal and reverse graphs
void GraphManager::CreateSharedArrowData(bool reverse_graph)
{
    std::vector<std::shared_ptr<arrow::Table>> *table;
    if(reverse_graph){
        table = &this->arrow_r_graphs;
        cout << "Creating shared Reverse Arrow graph\n";
    } else {
        table = &this->arrow_graphs;
        cout << "Creating shared Arrow graph\n";
    }
    for(auto i = 0; i < table->size(); i++){
        ArrowPointers temp;

        auto target_list = static_pointer_cast<arrow::ListArray>(
            (*table)[i]->column(0)->chunk(0)).get();
        temp.vertices = static_pointer_cast<arrow::UInt64Array>(
            target_list->values())->raw_values();
                
        temp.vertex_offsets = target_list->raw_value_offsets();
        
        auto time_outer_list = static_pointer_cast<arrow::ListArray>(
            (*table)[i]->column(1)->chunk(0)).get();
        auto time_inner_list = static_pointer_cast<arrow::ListArray>(time_outer_list->values()).get();
        temp.times = static_pointer_cast<arrow::Int64Array>(
            time_inner_list->values())->raw_values();

        temp.time_offsets_out = time_outer_list->raw_value_offsets();
        temp.time_offsets_in = time_inner_list->raw_value_offsets();

        if(reverse_graph){
            raw_r_arrow_graphs_shared.push_back(std::move(temp));
        } else {
            raw_arrow_graphs_shared.push_back(std::move(temp));
        }
        cout << "SUCCESS!!!(?)\n";
    }
    cout << GraphManager::raw_arrow_graphs_shared.size() << endl;
    cout << GraphManager::raw_r_arrow_graphs_shared.size() << endl;
}

// Copied from Orchestrator::InitializeServer()
arrow::Status GraphManager::InitializeCacheServer(const char* grpc_address, bool use_async)
{
    std::string server_address(grpc_address);

    grpc::ServerBuilder builder;

    grpc::EnableDefaultHealthCheckService(true);

    builder.SetMaxReceiveMessageSize(-1);
    // grpc::reflection::InitProtoReflectionServerBuilderPlugin();
    // Listen on the given address without any authentication mechanism.
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    // Register "service" as the instance through which we'll communicate with
    // clients. In this case it corresponds to an *synchronous* service.
    if(use_async){
        builder.RegisterService(&cache_server_service);
    } else {
        builder.RegisterService(&cache_server_service_sync);
    }
    builder.AddChannelArgument(GRPC_ARG_MAX_CONCURRENT_STREAMS, -1);
    // Finally assemble the server.
    // std::unique_ptr<Server> server(builder.BuildAndStart());
    cache_server = builder.BuildAndStart();
    std::cout << "Cache Server listening on " << server_address << std::endl;
    return arrow::Status::OK();
}

arrow::Status GraphManager::ShutdownServer(){
    cache_server->Shutdown();
    return arrow::Status::OK();
}
void GraphManager::PrintGraphs()
{
    cout << "Graph:\n";
    for(int i = 0; i < this->graph.size(); i++){
        cout<< "\n" << i << ":";
        for (auto a: this->graph[i]){
            cout << "\t" << a.first << "\n";
            for (auto b: a.second){
                cout << "\t\t" << b << endl;
            }
        }
    }

    cout << "Reverse Graph:\n";
    for(int i = 0; i < this->r_graph.size(); i++){
        cout<< "\n" << i << ":";
        for (auto a: this->r_graph[i]){
            cout << "\t" << a.first << "\n";
            for (auto b: a.second){
                cout << "\t\t" << b << endl;
            }
        }
    }
    cout << "\n\n";
}


void GraphManager::PrintArrowSize()
{
    cout << "Arrow size: " << this->arrow_graphs.size();
    cout << "\nReverse arrow size: " << this->arrow_r_graphs.size() << endl;
}

