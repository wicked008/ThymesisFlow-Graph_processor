#ifndef GRAPHMANAGER_H
#define GRAPHMANAGER_H

#pragma once
#include <atomic>
#include <condition_variable>
#include "graph_helper.h"
#include "graph_helper_arrow.h"
#include "custom_cache.h"

#include "tf_grpc_cache.grpc.pb.h"

#ifdef GRPCPP_GRPCPP_H
#error "gRPC headers should not be in public API"
#endif

#ifdef GRPCPP_PP_INCLUDE
#include <grpcpp/grpcpp.h>
#else
#include <grpc++/grpc++.h>
#endif

#ifndef align_up
	#define align_up(num, align) (((num) + ((align)-1)) & ~((align)-1))
#endif

#define USE_CACHE true

typedef struct{
    vector<u_int64_t> vertices;
    vector<vector<int64_t>> timestamps;
} AdjacancyList;

typedef struct{
    const arrow::ListType::offset_type *vertex_offsets;
    const u_int64_t *vertices;
    const arrow::ListType::offset_type *time_offsets_out;
    const arrow::ListType::offset_type *time_offsets_in;
    const int64_t *times;
} ArrowPointers;

struct AsyncCall {
    grpc::ClientContext context;
    tf_grpc_cache::CacheRequest request;
    tf_grpc_cache::CacheReply reply;
};

struct AsyncFastCall {
    grpc::ClientContext context;
    tf_grpc_cache::CacheRequestFast request;
    tf_grpc_cache::CacheReplyFast reply;
};

enum RunMode{
    LOCAL_RT,       // hybrid
    LOCAL_NATIVE,   // Offline C++ only
    LOCAL_ARROW,    // Offline Arrow only
    REMOTE_TF,      // Inherently-offline
    GRPC_SYNC,      // Remote w/ sync API
    GRPC_ASYNC      // Remote w/ async (callback) API
};

struct GraphConfig
{
    RunMode run_mode;
    bool skip_remote_init=true;
    bool detect_scatter_gather=false;
    bool detect_cycles=false;
    bool use_cache=true;
    bool real_time=false;
};

class CacheGrpcClient 
{
    public:
        double response_time;
        atomic_uint64_t calls_count;

        CacheGrpcClient(std::shared_ptr<grpc::Channel> gChannel);
        void Get(u_int64_t table_index, u_int64_t vertex, bool forward_graph,
            vector<u_int64_t> &vertices, vector<vector<int64_t>> &times, int &byte_size);
        void GetAsync(vector<u_int64_t> &table_indices, u_int64_t vertex
            , int64_t trans_time, long min_time, bool forward_graph, bool cache_in_use
            // , vector<u_int64_t> &vertices, vector<vector<int64_t>> &times
            , vector<bool> &cache_mask, vector<bool> &small_cache_mask
            , vector<CustomCache> *caches, vector<CustomCache> *caches_s
            , vector<u_int64_t> &result);
        void GetAsync(vector<u_int64_t> &table_indices, u_int64_t vertex
            , int64_t trans_time, long min_time, bool forward_graph, bool cache_in_use
            , vector<bool> &cache_mask, vector<bool> &small_cache_mask
            , vector<CustomCache> *caches, vector<CustomCache> *caches_s
            , vector<u_int64_t>& other, unordered_set<u_int64_t>& result);
        void GetFast(u_int64_t table_index, u_int64_t vertex, bool forward_graph,
            vector<u_int64_t> &vertices);

    private:
        unique_ptr<tf_grpc_cache::CacheServer::Stub> stub_;
};

class GraphManager
{
    private:
        unordered_map<u_int64_t, u_int64_t> unique_bank_ids;
        u_int64_t bank_count;

        vector<unordered_map<u_int64_t, std::deque<int64_t>>> graph;
        vector<unordered_map<u_int64_t, std::deque<int64_t>>> r_graph;
        
        int64_t time_window_size;
        int64_t search_window;
        int64_t latest_time;
        int64_t time_last_table_update;
        int64_t time_next_table_update;
        vector<std::deque<std::pair<u_int64_t, int64_t>>> transaction_buffer;
        vector<std::deque<std::pair<u_int64_t, int64_t>>> transaction_r_buffer;

        vector<std::pair<int64_t, int64_t>> time_range;
        vector<shared_ptr<arrow::Table>> arrow_graphs;
        vector<shared_ptr<arrow::Table>> arrow_r_graphs;

        shared_ptr<arrow::MemoryPool> memory_pool;

        // work around for remote memory, remote memory pool is buggy(?)
        // bool use_remote;
        // bool skip_remote_init = false;
        shared_ptr<arrow::MemoryPool> remote_memory_pool;
        vector<u_int64_t*> remote_targets;
        vector<int64_t*> remote_t_times;
        vector<u_int64_t*> remote_sources;
        vector<int64_t*> remote_s_times; 

        vector<u_int64_t> active_tables;
        // unordered_map<u_int64_t
        deque<edge> transaction_log;
        int cnt_arrow=0;
        int cnt_native=0;
        int cnt_skipped=0;

        std::vector<CustomCache> caches = vector<CustomCache>();
        std::vector<CustomCache> r_caches = vector<CustomCache>();
        
        std::vector<CustomCache> caches_s = vector<CustomCache>();
        std::vector<CustomCache> r_caches_s = vector<CustomCache>();

        // These would be required for the server version
        bool is_server=false;
        static std::unique_ptr<grpc::Server> cache_server;
        // Could be able to remove these two if ArrowPointers work
        // static vector<shared_ptr<arrow::Table>> arrow_graphs_shared;
        // static vector<shared_ptr<arrow::Table>> arrow_r_graphs_shared;
        static vector<ArrowPointers> raw_arrow_graphs_shared;
        static vector<ArrowPointers> raw_r_arrow_graphs_shared;
        
        vector<std::shared_ptr<CacheGrpcClient>> private_clients;


    public:
        GraphConfig graph_config;
        
        // bool use_grpc=false;
        // bool use_async=false;
        std::shared_ptr<CacheGrpcClient> client;
        std::atomic_int cache_hit=0;
        static std::atomic_int r_cache_hit;
        std::atomic_int cache_miss=0;
        std::atomic_int r_cache_miss=0;
        static std::atomic_int grpc_calls;

        GraphManager();
        GraphManager(vector<row>, unordered_map<u_int64_t, u_int64_t>
            , int number_trans=2048, shared_ptr<arrow::MemoryPool> memory_pool=nullptr
            , shared_ptr<arrow::MemoryPool> remote_memory_pool=nullptr 
            );
        GraphManager(unordered_map<u_int64_t, u_int64_t> unique_ids
            , shared_ptr<arrow::MemoryPool> memory_pool=nullptr
            , shared_ptr<arrow::MemoryPool> remote_memory_pool=nullptr 
            , const char *grpc_address=nullptr
            );
        GraphManager(const GraphManager& old);
        // ~GraphManager();

        // Getters & Setters
        vector<unordered_map<u_int64_t, deque<int64_t>>>& GetGraph();
        void SetSearchWindow(int64_t a);
        void UseRemote(bool);
        void SetSkipRemote(bool skip_remote);
        void MoveRemoteData(vector<u_int64_t*>& new_r_targets, vector<int64_t*>& new_r_target_times
            , vector<u_int64_t*>& new_r_sources, vector<int64_t*>& new_r_source_times);
        void AssignRemoteData(vector<u_int64_t*>& new_r_targets, vector<int64_t*>& new_r_target_times
            , vector<u_int64_t*>& new_r_sources, vector<int64_t*>& new_r_source_times);
        
        void SetCacheEjectionPolicy(EjectionMode ejection_mode);
        void SetCacheSize(int new_size);
        void CreateGrpcChannels(int num_channels);


        // Data/Graph Management related functions
        arrow::Status AddTransactionBatch(vector<row>&, int, int offset = 0);
        void UpdateAllGraphs(vector<row>&, int number_trans, int offset = 0);
        void UpdateBuffers(vector<row>, int, int offset = 0);
        void ClearBuffers(bool debug = false); 
        // creates from remote buffer
        arrow::Status CreateArrowGraphV1(arrow::MemoryPool*, bool debug = false);
        // creates from native graph
        arrow::Status CreateArrowGraph(arrow::MemoryPool*, bool debug = false);
        arrow::Status CreateRemoteArrowGraph(arrow::MemoryPool *, int index, bool is_normal, bool debug = false);

        // void ProcessBatch(vector<row>& transactions, int number_trans, int offset, int num_threads, int32_t* bins, bool real_time);
        void ProcessBatch(vector<row>& transactions, int number_trans, int offset, int num_threads, int32_t* sg_bins, int32_t* ce_bins);

        // Algorithm functions
        void DetectScatterGather(row& transaction, long window_size, int32_t* bins
            , vector<ArrowPointers> &arrow_pts, vector<ArrowPointers> &arrow_r_pts);
        void DetectScatterGatherOffline(row& transaction, long window_size, int32_t* bins=nullptr);

        void DetectCycle(row& transaction, long window_size, vector<u_int64_t> path
            , int cycle_length, int* bins
            , vector<ArrowPointers> &arrow_pt
        );
        void DetectCycleRef(row& transaction, long window_size, vector<u_int64_t>& path
            , int cycle_length, int* bins
            , vector<ArrowPointers> &arrow_pt
        );
        void DetectCycleOffline(row& transaction, long window_size, vector<u_int64_t> path
            , int cycle_length, int* bins
            , vector<u_int64_t> arrow_indices=std::vector<u_int64_t>()
            , vector<ArrowPointers> arrow_pt=std::vector<ArrowPointers>()
        );
        void DetectCycleRefOffline(row& transaction, long window_size, vector<u_int64_t>& path
            , int cycle_length, int* bins
            , vector<u_int64_t> *arrow_indices=nullptr
            , vector<ArrowPointers> *arrow_pt=nullptr
        );
        
        void ScanArrowTable(u_int64_t index, u_int64_t vertex, int64_t trans_time
            , long min_time, bool find_next, vector<u_int64_t>& result, bool exact_time_window=true
        );
        void ScanArrowTableRaw(u_int64_t index, u_int64_t vertex, int64_t trans_time
            , long min_time, bool find_next, vector<u_int64_t>& result, bool exact_time_window=true
            , ArrowPointers *arrow_pt=nullptr
        );
        void ScanGraph(u_int64_t vertex, int64_t trans_time
            , long min_time, bool find_next, vector<u_int64_t>& result);

        void IntersectArrowTable(arrow::Table* table, u_int64_t index, u_int64_t vertex, int64_t trans_time
            , long min_time, bool find_next, vector<u_int64_t>& other, unordered_set<u_int64_t>& result
            , bool exact_time_window=true);
        void IntersectArrowTableRaw(u_int64_t index, u_int64_t vertex, int64_t trans_time
            , long min_time, bool find_next, vector<u_int64_t>& other, unordered_set<u_int64_t>& result
            , bool exact_time_window=true, ArrowPointers *arrow_pt=nullptr
        );
        void IntersectGraph(u_int64_t vertex, int64_t trans_time
            , long min_time, bool find_next, vector<u_int64_t>& other, unordered_set<u_int64_t>& result);

        void ExtractArrowData(vector<u_int64_t> &arrow_indices, vector<ArrowPointers> &arrow_pointers
            , bool reverse_graph=false);

        void CreateSharedArrowData(bool reverse_graph=false);
        // Need two equivalent functions to "ScanArrowTableRaw" & "IntersecArrowTable" for gRPC
        // Note: May only need one. The data is being copied either way, so it's not possible to
        //      do in-place set intersection/filtering!
        // Also need extra functions for algorithms with gRPC?! NO, leads to many problems
        // Reason: extra if else conditions for different methods
        // Trying to keep all the same inputs. Will use same offset indexing to data traversal
        // For client side
        void ScanArrowTableGRPC(u_int64_t index, u_int64_t vertex, int64_t trans_time
            , long min_time, bool find_next, vector<u_int64_t>& result, bool exact_time_window=true
        );
        void ScanArrowTableGRPC(vector<u_int64_t> &indices, u_int64_t vertex, int64_t trans_time
            , long min_time, bool find_next, vector<u_int64_t>& result
        );
        void IntersectArrowTableGRPC(vector<u_int64_t> &indices, u_int64_t vertex, int64_t trans_time
            , long min_time, bool find_next, vector<u_int64_t>& other, unordered_set<u_int64_t>& result
        );
        // For server side
        // Scans the static (shared) arrow tables
        static void ScanSharedTableFast(u_int64_t index, u_int64_t vertex, bool find_next,
            tf_grpc_cache::CacheReplyFast* response);
        static void ScanSharedTable(u_int64_t index, u_int64_t vertex, bool find_next,
            tf_grpc_cache::CacheReply* response);
        
        static arrow::Status InitializeCacheServer(const char* grpc_address, bool use_async);
        static arrow::Status ShutdownServer();

        // Debug functions
        void PrintGraphs();
        void PrintBuffers();
        void PrintArrowSize();
        
        vector<std::unordered_map<u_int64_t, u_int64_t>> cache_count;
};

#endif
