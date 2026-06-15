#pragma once 

#include <arrow/api.h>
#include <arrow/io/api.h>
#include <arrow/result.h>
#include <arrow/compute/api.h>
#include <arrow/compute/api.h>

#include <iostream>
#include <vector>
#include <set>
#include <chrono>

#include "GraphManager.h"
#include "graph_helper.h"
#include "graph_helper_arrow.h"

#include "common.h"

#define BATCH_SIZE 2048
#define NUMBER_BATCHES 58500  // 15575 // 4500-3750 // 900-550 // 15500-14150 // 14300-14150 // 2479-750 // 15575 // 2479 // 2980
#define NUMBER_SG_WINDOWS 4
#define NUMBER_CE_WINDOWS 3
#define S_DATA_OFFSET 0 // 3750 // 550 // 14150 //10000 //1980 // 10000 //5000 // 50000

#define GRPC_LOCAL false
#define GRPC_USE_RAM false

#ifndef align_up
	#define align_up(num, align) (((num) + ((align)-1)) & ~((align)-1))
#endif

using Clock = std::chrono::high_resolution_clock;
using TimePoint = std::chrono::time_point<Clock>;

arrow::Status TestGraphManagerGrpc()
{
    std::cout << "Testing the functionality of GraphManager's gRPC on HPI\n\n";

    auto arrowBuildInfo = arrow::GetBuildInfo();

    std::cout << "Arrow version=" << arrowBuildInfo.version_string << std::endl;
    arrow::Orchestrator orc;
    std::cout << "Number of OMP Threads: " << omp_get_num_threads() << endl;

    // fp03
    ARROW_RETURN_NOT_OK(orc.AddDeviceLocal(
    0, true, "0.0.0.0:6000",
    (void*)0x900000000000, 31UL*1024*1024*1024));
    ARROW_RETURN_NOT_OK(orc.MapDevice(0));

    // // fp03 AGAIN
    // ARROW_RETURN_NOT_OK(orc.AddDeviceFile(
    // 1, false, "127.0.0.1:6001",
    // (void*)0xB00000000000, 31UL*1024*1024*1024, std::string("/dev/mishmem-s1")
    // ));

    // fp04
    ARROW_RETURN_NOT_OK(orc.AddDeviceFile(
    1, false, "172.20.32.88:6001",
    (void*)0xB00000000000, 31UL*1024*1024*1024, std::string("/dev/mishmem-s1")
    ));
    ARROW_RETURN_NOT_OK(orc.MapDevice(1));

    ARROW_RETURN_NOT_OK(orc.InitializeServer());
    orc.WaitAllDevicesOnline();

    orc.PrintConfig();

    ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::tf_device> dev, orc.GetDevice(0));
    std::shared_ptr<arrow::MemoryPool> local_memory_pool = dev->memory_pool;
    // Remote memory pool is not used in this scenario
    ARROW_ASSIGN_OR_RAISE(shared_ptr<arrow::tf_device> dev_remote, orc.GetDevice(1));
    std::shared_ptr<arrow::MemoryPool> remote_memory_pool = dev_remote->memory_pool;

    TimePoint t_start, t_end, t_start_total;
    double t_test;
    double max_duration = 30 * 60; // 20 minutes
    // Data is read locally
    vector<string> columns;
    vector<row> rows;
    unordered_map<u_int64_t, u_int64_t> unique_ids;
    std::cout << "Started reading data!\n";

    // string file_name = "../LI-Small-ordered.csv";
    // string file_name = "../HI-Small-Full-ordered.csv";
    // string file_name = "../HI-Medium-Full-ordered.csv";
    // string file_name = "../LI-Large-ordered.csv";
    string file_name = "../HI-Large-Full-ordered.csv";
    readCSV(file_name, true, columns, rows);
    std::cout << "Finished reading data! " << file_name << "\n";
    u_int64_t num_accounts = CreateUniqueId(rows, unique_ids, false);
    vector<unordered_map<u_int64_t, vector<long> >> graph(num_accounts);
    t_start = Clock::now();
    CreateInMemoryGraph(rows, unique_ids, graph);
    t_end = Clock::now();
    t_test = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
    std::cout << "Creating native graph: " << t_test << " [s]\n";

    vector<unordered_map<u_int64_t, vector<long> >> r_graph(num_accounts);
    t_start = Clock::now();
    CreateReverseInMemoryGraph(rows, unique_ids, r_graph);
    t_end = Clock::now();
    t_test = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
    std::cout << "Creating REVERSE native graph: " << t_test << " [s]\n";

    std::shared_ptr<arrow::Table> table, r_table;
    t_start = Clock::now();
    ARROW_ASSIGN_OR_RAISE(table, CreateArrowInMemoryGraphV2(graph, local_memory_pool.get(), false, false));
    t_end = Clock::now();
    t_test = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
    std::cout << "Creating arrow graph: " << t_test << " [s]\n";
    
    t_start = Clock::now();
    ARROW_ASSIGN_OR_RAISE(r_table, CreateArrowInMemoryGraphV2(r_graph, local_memory_pool.get(), true, false));
    t_end = Clock::now();
    t_test = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
    std::cout << "Creating arrow REVERSE graph: " << t_test << " [s]\n";
    
    ARROW_RETURN_NOT_OK(waitFor(STATE_LOCAL_INIT_DONE));

    // Waits for the remote to load data as well and prepare gRPC server
    ARROW_RETURN_NOT_OK(waitFor(STATE_REMOTE_INIT_DONE));
    

    int batch_size = BATCH_SIZE;
    int num_batches = NUMBER_BATCHES;
    int window_size = 3600 * 24;
    int total_patterns[4] = {};
    int offset = 0;
    int offset_end = 0;
    vector<int32_t> sc_bins(31);
    vector<int32_t> ce_bins(11);
    vector<int> threads = {48};
    vector<int> sg_windows = {720}; 
    vector<SCPattern> patterns;
    double throughput[num_batches][8];
    // GraphManager graph_manager = GraphManager(unique_ids, local_memory_pool, nullptr);
    GraphManager graph_manager = GraphManager(unique_ids, local_memory_pool, remote_memory_pool);
    graph_manager.graph_config.real_time = false;
    graph_manager.UseRemote(false);
    graph_manager.SetSkipRemote(true);
    // graph_manager.UseRemote(true);
    // graph_manager.SetSkipRemote(false);
    
    int temp1=0, temp2=0;
    int i = 0;
    // while(true)
    // {
    //     temp2 = std::min(batch_size, (int)rows.size()-temp1);
    //     graph_manager.AddTransactionBatch(rows, temp2, temp1);
    //     if(i++ % 1000 == 0)
    //         cout << "Added batch #" << i << " to the GraphManager in " << " s\n";
    //     temp1 += batch_size;
    //     if (temp1 >= rows.size()){
    //         cout << "#transactions added: " << temp1 << " - last batch size: " << temp2 << endl;
    //         break;
    //     }    
    // }
    int cache_sizes[4] = {0, 4096, 2*4096, 4*4096};
    double performance[NUMBER_BATCHES][8] = {};
    // int r=0, c=0;
    for(auto window: sg_windows){
        for(auto thread: threads){
            // c = 0;
            omp_set_num_threads(thread);
            cout << "\n*** Starting Benchmark with TW=" << window << "[h] & thread=" << thread << endl;
                
            total_patterns[0] = 0;
            total_patterns[1] = 0;
            total_patterns[2] = 0;
            total_patterns[3] = 0;

            // GraphManager local_manager(graph_manager);
            // local_manager.SetSearchWindow(window*3600);
            // // local_manager.use_grpc = true;
            // local_manager.graph_config.detect_cycles = true;
            // local_manager.graph_config.detect_scatter_gather = false;
            // local_manager.graph_config.skip_remote_init = true;
            // // local_manager.graph_config.run_mode = RunMode::LOCAL_ARROW;
            // local_manager.graph_config.run_mode = RunMode::GRPC_ASYNC;
            // local_manager.cache_hit = 0;
            // local_manager.cache_miss = 0;
            // local_manager.client = std::make_shared<CacheGrpcClient>(
            //     grpc::CreateChannel("172.20.32.88:6002", grpc::InsecureChannelCredentials()));
            // cout << "Created a stub in the new GraphManager\n";
            // local_manager.graph_config.use_cache = true;
            
            // // local_manager.client = std::make_shared<CacheGrpcClient>(
            // // grpc::CreateChannel("127.0.0.1:6002", grpc::InsecureChannelCredentials()));
            // // cout << "Created a LOCAL async stub in the new GraphManager\n";
            
            GraphManager local_manager2(graph_manager);
            local_manager2.SetSearchWindow(window*3600);
            // local_manager.use_grpc = true;
            local_manager2.graph_config.detect_cycles = false;
            local_manager2.graph_config.detect_scatter_gather = true;
            local_manager2.graph_config.skip_remote_init = false;
            // local_manager2.graph_config.run_mode = RunMode::LOCAL_ARROW;
            local_manager2.graph_config.real_time = true;
            local_manager2.graph_config.run_mode = RunMode::REMOTE_TF;
            // local_manager2.CreateGrpcChannels(1);
            // local_manager2.graph_config.run_mode = RunMode::GRPC_SYNC;
            local_manager2.cache_hit = 0;
            local_manager2.cache_miss = 0;
            
            GraphManager local_manager3(graph_manager);
            local_manager3.SetSearchWindow(window*3600);
            // local_manager.use_grpc = true;
            local_manager3.graph_config.detect_cycles = false;
            local_manager3.graph_config.detect_scatter_gather = true;
            local_manager3.graph_config.skip_remote_init = true;
            local_manager3.graph_config.real_time = true;
            local_manager3.graph_config.run_mode = RunMode::LOCAL_ARROW;
            // local_manager3.graph_config.run_mode = RunMode::REMOTE_TF;
    
            double t_delta[4] = {0, 0, 0, 0};
            double temp, timer_2;
            /*
            for(int m = 2; m < 4; m++){
                int cache_hit_counter = 0;
                int cache_miss_counter = 0;
                t_delta[0] = 0;
                if(m == 0){
                    local_manager.graph_config.use_cache = false;
                } else {
                    local_manager.SetCacheSize(cache_sizes[m]);
                }    
            for(int i = 0; i < num_batches; i++){
                if (i % 50 == 0) 
                    cout << "\t*** Hybrid Async #Batch " << i << "/" << num_batches 
                        << " w/ cache: " << cache_sizes[m] << endl;
                // total_patterns[0] = 0;
                offset = (i+S_DATA_OFFSET)*batch_size;
                offset_end = offset + batch_size;
                // offset_end = offset + 100;
                // std::cout << "\n#" << i << ": " << "transactions " << offset << " till " << offset_end << endl;
                
                // With GraphManager, i.e., hybrid                   
                t_start = Clock::now();
                local_manager.ProcessBatch(rows, batch_size, offset, thread, &sc_bins[0], ce_bins.data());

                // #pragma omp parallel for shared(sc_bins)
                // for(int j = offset; j < offset_end; j++){
                //     local_manager.DetectScatterGather(rows[j], window*3600, &sc_bins[0]);
                // }        
                t_end = Clock::now();
                // for (int j = 0; j < 31; j++){
                //     total_patterns[0] += sc_bins[j];
                //     sc_bins[j] = 0;
                // }
                for (int j = 0; j < 11; j++){
                    total_patterns[0] += ce_bins[j];
                    ce_bins[j] = 0;
                }
                temp = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
                t_delta[0] += temp;
                timer_2 += temp;
                // std::cout << "[new] Found SC Patterns :\t" << total_patterns[0] << "\t" << temp << endl; 
                // std::cout << "Batch #" << i << ":\t #Trans/s: " << batch_size/temp << endl;
                
                performance[i][2*m] = (batch_size)/temp;
                performance[i][2*m+1] = (double)local_manager.cache_hit/(double)(local_manager.cache_hit+local_manager.cache_miss);
                cache_hit_counter += local_manager.cache_hit;
                cache_miss_counter += local_manager.cache_miss;
                // if (i % 25 == 0)
                // {
                //     if(m != 3){
                //         // cout << "\tHit percentage: " << (double)local_manager.cache_hit/(double)(local_manager.cache_hit+local_manager.cache_miss) << endl;
                //         // performance[i][2*m] = (batch_size)/temp;
                //         // performance[i][2*m+1] = (double)local_manager.cache_hit/(double)(local_manager.cache_hit+local_manager.cache_miss);
                //         std::cout << "w/cahce Batch #" << i << ":\t #Trans/s: " << (25*batch_size)/timer_2 << endl;
                //     } else {
                //         // performance[i/1][0] = (1*batch_size)/timer_2;
                //         std::cout << "Batch #" << i << ":\t #Trans/s: " << (25*batch_size)/timer_2 << endl;
                //     }
                //     timer_2 = 0;
                //     // cout << i << "\t Cache hit / (hit+miss)\t\t" << local_manager.cache_hit << "/" << 
                //     // local_manager.cache_miss+local_manager.cache_hit << endl;
                // }
                local_manager.cache_hit = 0;
                local_manager.cache_miss = 0;
                // if(i == 500)
                    // FloatArrayToCsv(&performance[0][0], num_batches, 8, "HI-Small-CE-cache-throughput(2).csv");
                    // FloatArrayToCsv(&performance[0][0], num_batches, 8, "HI-Small-SG-cache-throughput(2).csv");
                    // FloatArrayToCsv(&performance[0][0], num_batches, 8, "HI-Medium-SG-cache-throughput(p).csv");
                    // FloatArrayToCsv(&performance[0][0], num_batches, 8, "HI-Medium-CE-cache-throughput(p2).csv");

            }
            // cout << "\nNumber of gRPC/s:\t" << double(local_manager.cache_miss)/t_delta[0] << endl;
            // cout << "\nNumber of gRPC/s:\t" << double(cache_miss_counter)/t_delta[0] << endl;
            std::cout << "*** Hybrid Async through put in transmissions/second:\t ";
            std::cout << (batch_size*num_batches)/t_delta[0] << endl;
            // // cout << " Cache hit / (hit+miss)\t\t" << local_manager.cache_hit << "/" << 
            // // local_manager.cache_miss+local_manager.cache_hit << endl;
            // cout << "Hit percentage: " << (double)local_manager.cache_hit/(double)(local_manager.cache_hit+local_manager.cache_miss) << endl;
            cout << " Cache hit / (hit+miss)\t\t" << cache_hit_counter << "/" << 
                cache_hit_counter+cache_miss_counter << 
                "\t" << (double)cache_hit_counter / double(cache_hit_counter+cache_miss_counter)<< endl;
            // cout << "Hit percentage: " << (double)cache_hit_counter/(double)(cache_hit_counter+cache_miss_counter) << endl;
            // FloatArrayToCsv(&performance[0][0], num_batches, 8, "HI-Small-CE-cache-throughput(p).csv");
            // FloatArrayToCsv(&performance[0][0], num_batches, 8, "HI-Small-CE-cache-throughput(p)-local.csv");
            FloatArrayToCsv(&performance[0][0], num_batches, 8, "HI-Medium-CE-cache-throughput(p)-remote.csv");
            }
            
            // FloatArrayToCsv(&performance[0][0], num_batches, 8, "HI-Small-CE-cache-throughput(2).csv");
            // FloatArrayToCsv(&performance[0][0], num_batches, 8, "HI-Small-SG-cache-throughput(2).csv");
            // FloatArrayToCsv(&performance[0][0], num_batches, 8, "HI-Medium-SG-cache-throughput(p).csv");
            // FloatArrayToCsv(&performance[0][0], num_batches, 8, "HI-Medium-CE-cache-throughput(p2).csv");
            */
            t_start_total = Clock::now();
            for(int i = 0; i < num_batches; i++){
                if (i % 500 == 0){
                    cout << "\t*** Hybrid TF #Batch " << i << "/" << num_batches << endl;
                    cout << total_patterns[1] << "\t throughput till now: " << (i*batch_size)/t_delta[1] << endl;
                } // total_patterns[0] = 0;
                offset = (i+S_DATA_OFFSET)*batch_size;
                offset_end = offset + batch_size;
                // offset_end = offset + 100;
                // std::cout << "\n#" << i << ": " << "transactions " << offset << " till " << offset_end << endl;
                // offset = 0;
                // offset_end = rows.size();
                // With GraphManager, i.e., hybrid    
                local_manager2.AddTransactionBatch(rows, batch_size, offset);              
                t_start = Clock::now();
                local_manager2.ProcessBatch(rows, batch_size, offset, thread, &sc_bins[0], ce_bins.data());
                // local_manager2.ProcessBatch(rows, rows.size(), offset, thread, &sc_bins[0], nullptr);

                // #pragma omp parallel for shared(sc_bins)
                // for(int j = offset; j < offset_end; j++){
                //     local_manager.DetectScatterGather(rows[j], window*3600, &sc_bins[0]);
                // }        
                t_end = Clock::now();
                for (int j = 0; j < 31; j++){
                    total_patterns[1] += sc_bins[j];
                    sc_bins[j] = 0;
                }
                // for (int j = 0; j < 11; j++){
                //     total_patterns[1] += ce_bins[j];
                //     ce_bins[j] = 0;
                // }
                temp = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
                t_delta[1] += temp;
                performance[i][0] = batch_size/temp;
                if(std::chrono::duration<double, std::milli>(t_end - t_start_total).count()/1000 > max_duration){
                    cout << "Reached max duration for the test: TW = " << window << " & thread = " << thread << endl; 
                    cout << "\t*** Hybrid TF #Batch " << i << "/" << num_batches << endl;
                    cout << total_patterns[1] << "\t throughput till now: " << ((i+1)*batch_size)/t_delta[1] << endl;
                    cout << "Resetting the duration: " << max_duration << endl;
                    FloatArrayToCsv(&performance[0][0], num_batches, 8, "HI-Large-SG-TF-throughput(12).csv");
                    t_start_total = Clock::now(); 
                    // break;
                }
                // std::cout << "[new] Found SC Patterns :\t" << total_patterns[0] << "\t" << temp << endl; 
                // std::cout << "Batch #" << i << ":\t #Trans/s: " << batch_size/temp << endl;
                // throughput[i][0] = batch_size/temp;
            }
            // FloatArrayToCsv(&performance[0][0], num_batches, 8, "HI-Medium-CE-TF-throughput(p2).csv");
            // FloatArrayToCsv(&performance[0][0], num_batches, 8, "HI-Medium-SG-TF-throughput(p2).csv");
            std::cout << "*** Hybrid TF through put in transmissions/second:\t ";
            std::cout << (batch_size*num_batches)/t_delta[1] << endl;
            // cout << " Cache hit / (hit+miss)\t\t" << local_manager2.cache_hit << "/" << 
            // local_manager2.cache_miss+local_manager2.cache_hit << endl;
            // cout << "Hit percentage: " << (double)local_manager2.cache_hit/(double)(local_manager2.cache_hit+local_manager2.cache_miss) << endl;
            
            FloatArrayToCsv(&performance[0][0], num_batches, 8, "HI-Large-SG-TF-throughput(12).csv");
            
            t_start_total = Clock::now();
            for(int i = 0; i < num_batches; i++){
                if (i % 500 == 0){
                    cout << "\t*** Hybrid local #Batch " << i << "/" << num_batches << endl;
                    cout << total_patterns[2] << "\t throughput till now: " << (i*batch_size)/t_delta[2] << endl;
                }
                 offset = (i+S_DATA_OFFSET)*batch_size;
                offset_end = offset + batch_size;
                // offset_end = offset + 100;
                // std::cout << "\n#" << i << ": " << "transactions " << offset << " till " << offset_end << endl;
                
                local_manager3.AddTransactionBatch(rows, batch_size, offset);              
                // With GraphManager, i.e., hybrid                   
                t_start = Clock::now();
                local_manager3.ProcessBatch(rows, batch_size, offset, thread, &sc_bins[0], ce_bins.data());

                // #pragma omp parallel for shared(sc_bins)
                // for(int j = offset; j < offset_end; j++){
                //     local_manager.DetectScatterGather(rows[j], window*3600, &sc_bins[0]);
                // }        
                t_end = Clock::now();
                for (int j = 0; j < 31; j++){
                    total_patterns[2] += sc_bins[j];
                    sc_bins[j] = 0;
                }
                // for (int j = 0; j < 11; j++){
                //     total_patterns[2] += ce_bins[j];
                //     ce_bins[j] = 0;
                // }
                temp = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
                t_delta[2] += temp;
                if(std::chrono::duration<double, std::milli>(t_end - t_start_total).count()/1000 > max_duration){
                    cout << "Reached max duration for the test: TW = " << window << " & thread = " << thread << endl; 
                    cout << "\t*** Hybrid local #Batch " << i << "/" << num_batches << endl;
                    cout << total_patterns[2] << "\t throughput till now: " << ((i+1)*batch_size)/t_delta[2] << endl;
                    cout << "Resetting the duration: " << max_duration << endl;
                    FloatArrayToCsv(&performance[0][0], num_batches, 8, "HI-Large-SG-TF-throughput(12).csv");
                    t_start_total = Clock::now(); 
                    // break;
                }
                // throughput[i][0] = batch_size/temp;
                performance[i][1] = batch_size/temp;
                // std::cout << "[new] Found SC Patterns :\t" << total_patterns[0] << "\t" << temp << endl; 
                // std::cout << "Batch #" << i << ":\t #Trans/s: " << batch_size/temp << endl;

            }
            // FloatArrayToCsv(&performance[0][0], num_batches, 8, "HI-Medium-SG-TF-throughput(p2).csv");
            std::cout << "*** Hybrid Local through put in transmissions/second:\t ";
            std::cout << (batch_size*num_batches)/t_delta[2] << endl;
 
            // for(int i = 0; i < num_batches; i++){
            //     if (i % 1000 == 0) cout << "\t*** Static C++ #Batch " << i << "/" << num_batches << endl;
            //     // total_patterns[0] = 0;
            //     offset = (i+S_DATA_OFFSET)*batch_size;
            //     offset_end = offset + batch_size;
            //     // std::cout << "\n#" << i << ": " << "transactions " << offset << " till " << offset_end << endl;
                
            //     // /*  With C++ Native
            //     t_start = Clock::now();
            //     #pragma omp parallel for shared(patterns, sc_bins)
            //     for(int j = offset; j < offset_end; j++){
            //         edge e = edge{unique_ids[rows[j].from], unique_ids[rows[j].to], (long)rows[j].timestamp};
            //         DetectScatterGather_V2(e, graph, r_graph, patterns, window*3600 , &sc_bins[0]);    
                    
            //         // vector<u_int64_t> path = {};
            //         // vector<vector<u_int64_t>> cycles = {};
            //         // edge e = edge{unique_ids[rows[j].from], unique_ids[rows[j].to], (long)rows[j].timestamp};
            //         // path.push_back(e.from);
            //         // path.push_back(e.to);
            //         // int temp = FindCycle(graph, 10, path, cycles, 0, e.time, window * 3600
            //         // , ce_bins.data()
            //         // );
            //         // path.clear();
            //     }
            //     t_end = Clock::now();
            //     temp = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
            //     t_delta[1] += temp;
            //     // total_patterns[1] = 0;
            //     for (int j = 0; j < 31; j++){
            //         total_patterns[1] += sc_bins[j];
            //         sc_bins[j] = 0;
            //     }
            //     // std::cout << "[old] Found SC Patterns :\t" << total_patterns[1] << "\t"<< temp << endl; 
            //     // std::cout << "Batch #" << i << ":\t #Trans/s: " << batch_size/temp << endl;
            //     // */
            // }
            // std::cout << "*** Static native C++ through put in transmissions/second:\t ";
            // std::cout << (batch_size*num_batches)/t_delta[1] << endl;

            
            // for(int i = 0; i < num_batches; i++){
            //     if (i % 500 == 0) cout << "\t*** Static Arrow #Batch " << i << "/" << num_batches << endl;
            //     offset = (i+S_DATA_OFFSET)*batch_size;
            //     offset_end = offset + batch_size;
            //     // /* With Arrow
            //     // offset = 0;
            //     // offset_end = rows.size();
            //     t_start = Clock::now();
            //     // cout << "Starting local arrow\n";
            //     #pragma omp parallel for shared(patterns, sc_bins, ce_bins, graph, window)
            //     for(int j = offset; j < offset_end; j++){
            //         // edge e = edge{unique_ids[rows[j].from], unique_ids[rows[j].to], (long)rows[j].timestamp};
            //         // DetectScatterGather_V2(table, r_table, e, patterns, window*3600, &sc_bins[0], false);
                
            //         vector<u_int64_t> path = {};
            //         vector<vector<u_int64_t>> cycles = {};
            //         edge e = edge{unique_ids[rows[j].from], unique_ids[rows[j].to], (long)rows[j].timestamp};
            //         path.push_back(e.from);
            //         path.push_back(e.to);
            //         int temp_v1 = FindCycle_V2(table.get(), 10, path, cycles, 0, e.time, window * 3600
            //             , ce_bins.data()
            //             );
            //         // int temp = FindCycle(graph, 10, path, cycles, 0, e.time, window * 3600
            //         // , ce_bins.data()
            //         // );
            //         path.clear();
            //     }
                
            //     t_end = Clock::now();
            //     temp = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
            //     t_delta[3] += temp;
            //     // total_patterns[3] = 0;
            //     // for (int j = 0; j < 31; j++){
            //     //     total_patterns[3] += sc_bins[j];
            //     //     sc_bins[j] = 0;
            //     // }
            //     for (int j = 0; j < 11; j++){
            //         total_patterns[3] += ce_bins[j];
            //         ce_bins[j] = 0;
            //     }
            //     // std::cout << "[old arrow] Found SC Patterns :\t" << total_patterns[2] << "\t" << temp << endl; 
            //     // std::cout << "Batch #" << i << ":\t #Trans/s: " << batch_size/temp << endl;
            //     // */
            //     // throughput[i][1] = batch_size/temp;
            //     // performance[i][2] = batch_size/temp;
            // }
            // // FloatArrayToCsv(&performance[0][0], num_batches, 8, "HI-Medium-SG-TF-throughput(p2).csv");
            // // FloatArrayToCsv(&performance[0][0], num_batches, 8, "HI-Small-CE-TF-throughput(p550-900).csv");
            // // std::cout << "*** Static Arrow through put in transmissions/second:\t ";
            // // std::cout << (batch_size*num_batches)/t_delta[3] << endl;
            

            // assert(total_patterns[0] == total_patterns[2]);
            // assert(total_patterns[2] == total_patterns[1]);
            std::cout << "\n*** Results of Benchmark with TW=" << window << "[h] & thread=" << thread << endl;  
            // << ", remote= "<< using_remote << endl;
            // std::cout << "*** Through put in transmissions/second: \n C++ \t Arrow \t\t Hybrid\n ";
            // std::cout << (batch_size*num_batches)/t_delta[1] << " \t " 
            //     << (batch_size*num_batches)/t_delta[2] << " \t " << (batch_size*num_batches)/t_delta[0] << endl;
            // std::cout << total_patterns[1] << ")\t(" << total_patterns[2] << ")\t(" << total_patterns[0] << endl;
            
            std::cout << "*** Through put in transmissions/second: \n gRPC \t\t TF \t\t Local \t\t Arrow\n ";
            std::cout << (batch_size*num_batches)/t_delta[0] << " \t\t " 
                << (batch_size*num_batches)/t_delta[1] << " \t\t " << (batch_size*num_batches)/t_delta[2] 
                << "\t\t" << (batch_size*num_batches)/t_delta[3] << endl;
            // std::cout << rows.size()/t_delta[0] << " \t\t " 
            //     << rows.size()/t_delta[1] << " \t\t " << rows.size()/t_delta[2] 
            //     << "\t\t" << rows.size()/t_delta[3] << endl;
            std::cout << total_patterns[0] << ")\t(" << total_patterns[1] << ")\t(" << total_patterns[2]
                << ")\t(" << total_patterns[3] << endl;
            // if(!using_remote)   throughput[r][c++] = (batch_size*num_batches)/t_delta[1];  
            // throughput[r][c++] = (batch_size*num_batches)/t_delta[2];
            // throughput[r][c++] = (batch_size*num_batches)/t_delta[0];  
            // if(using_remote){
            //     skip_remote_init = true;
            // }
            
            // r++;
        }
    }
    
    // FloatArrayToCsv(&throughput[0][0], 6, 5, "HI-Medium-throughput.csv");
    // FloatArrayToCsv(&throughput[0][0], num_batches, 2, "HI-Medium-CE-throughput.csv");
    // FloatArrayToCsv(&throughput[0][0], num_batches, 2, "HI-Medium-CE-realtime-throughput.csv");
    // FloatArrayToCsv(&throughput[0][0], num_batches, 2, "HI-Small-SG-realtime-throughput.csv");
    // FloatArrayToCsv(&throughput[0][0], num_batches, 2, "HI-Medium-CE-grpc-throughput.csv");
    // FloatArrayToCsv(&performance[0][0], 250, 3, "HI-Small-CE-grpc-throughput.csv");
    // FloatArrayToCsv(&performance[0][0], 250, 3, "HI-Small-SG-grpc-throughput.csv");
    // orc.PrintConfig();
    ARROW_RETURN_NOT_OK(waitFor(STATE_POST_INIT));

    ARROW_RETURN_NOT_OK(waitFor(STATE_FILL1_DONE));

    ARROW_RETURN_NOT_OK(waitFor(STATE_FILL1_DONEWAIT));

    ARROW_RETURN_NOT_OK(waitFor(STATE_FILL3_DONE));

    ARROW_RETURN_NOT_OK(waitFor(STATE_PRE_PROG_END));
    ARROW_RETURN_NOT_OK(waitFor(STATE_PROG_DONE));
    ARROW_RETURN_NOT_OK(orc.ShutdownServer());

    return arrow::Status::OK();
}

/* Tests successful functionallity of the GraphManager in remote memory
    Requires client1 to do absolutely NOTHING and just wait
*/
arrow::Status TestGraphManager()
{
    std::cout << "Testing the functionality of GraphManager on HPI\n\n";

    auto arrowBuildInfo = arrow::GetBuildInfo();

    std::cout << "Arrow version=" << arrowBuildInfo.version_string << std::endl;
    arrow::Orchestrator orc;
    std::cout << "Number of OMP Threads: " << omp_get_num_threads() << endl;

    // fp03
    ARROW_RETURN_NOT_OK(orc.AddDeviceLocal(
    0, true, "0.0.0.0:6000",
    (void*)0x900000000000, 31UL*1024*1024*1024));
    ARROW_RETURN_NOT_OK(orc.MapDevice(0));

    // fp04
    ARROW_RETURN_NOT_OK(orc.AddDeviceFile(
    1, false, "172.20.32.88:6001",
    (void*)0xB00000000000, 31UL*1024*1024*1024, std::string("/dev/mishmem-s1")
    ));
    ARROW_RETURN_NOT_OK(orc.MapDevice(1));

    ARROW_RETURN_NOT_OK(orc.InitializeServer());
    orc.WaitAllDevicesOnline();

    orc.PrintConfig();

    ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::tf_device> dev, orc.GetDevice(0));
    std::shared_ptr<arrow::MemoryPool> local_memory_pool = dev->memory_pool;
    ARROW_ASSIGN_OR_RAISE(shared_ptr<arrow::tf_device> dev_remote, orc.GetDevice(1));
    std::shared_ptr<arrow::MemoryPool> remote_memory_pool = dev_remote->memory_pool;


    ARROW_RETURN_NOT_OK(waitFor(STATE_LOCAL_INIT_DONE));

    TimePoint t_start, t_end;
    double t_test;
    // Data is read locally
    vector<string> columns;
    vector<row> rows;
    unordered_map<u_int64_t, u_int64_t> unique_ids;
    std::cout << "Started reading data!\n";

    // string file_name = "../LI-Small-ordered.csv";
    // string file_name = "../HI-Small-Full-ordered.csv";
    string file_name = "../HI-Medium-Full-ordered.csv";
    // string file_name = "../LI-Large-ordered.csv";
    readCSV(file_name, true, columns, rows);
    std::cout << "Finished reading data! " << file_name << "\n";
    u_int64_t num_accounts = CreateUniqueId(rows, unique_ids, false);
    vector<unordered_map<u_int64_t, vector<long> >> graph(num_accounts);
    t_start = Clock::now();
    CreateInMemoryGraph(rows, unique_ids, graph);
    t_end = Clock::now();
    t_test = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
    std::cout << "Creating native graph: " << t_test << " [s]\n";

    vector<unordered_map<u_int64_t, vector<long> >> r_graph(num_accounts);
    t_start = Clock::now();
    CreateReverseInMemoryGraph(rows, unique_ids, r_graph);
    t_end = Clock::now();
    t_test = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
    std::cout << "Creating REVERSE native graph: " << t_test << " [s]\n";

    std::shared_ptr<arrow::Table> table, r_table;
    t_start = Clock::now();
    ARROW_ASSIGN_OR_RAISE(table, CreateArrowInMemoryGraphV2(graph, local_memory_pool.get(), false, false));
    t_end = Clock::now();
    t_test = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
    std::cout << "Creating arrow graph: " << t_test << " [s]\n";
    
    t_start = Clock::now();
    ARROW_ASSIGN_OR_RAISE(r_table, CreateArrowInMemoryGraphV2(r_graph, local_memory_pool.get(), true, false));
    t_end = Clock::now();
    t_test = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
    std::cout << "Creating arrow REVERSE graph: " << t_test << " [s]\n";
    
    /* CREATING REMOTE TABLES HERE MANUALLY!!! *************************************/
    auto col_2 = static_pointer_cast<arrow::ListArray>(table->column(0)->chunk(0));
    auto col_2_inner = static_pointer_cast<arrow::UInt64Array>(col_2->values());
    auto col_2_raw = col_2_inner->raw_values();
    uint64_t size = align_up(col_2_inner->length()*8, 128)/8;
    cout << "\n\nSize: " << col_2_inner->length() << " -> " << size << endl;
    uint64_t* column_2;
    ARROW_RETURN_NOT_OK(remote_memory_pool->Allocate(size*8, (uint8_t**)&column_2));
    assert(col_2_inner->length() <= size);
    for (int i = 0; i < col_2_inner->length(); i++) {
        column_2[i] = col_2_raw[i];
    }
    // remote_graph->target = &column_2[0];
    cout << column_2 << "\t [v2] Second column initialized!\n";

    auto col_3 = static_pointer_cast<arrow::ListArray>(table->column(1)->chunk(0));
    auto col_3_inner_1 = static_pointer_cast<arrow::ListArray>(col_3->values());
    auto col_3_inner_2 = static_pointer_cast<arrow::Int64Array>(col_3_inner_1->values());
    auto col_3_raw = col_3_inner_2->raw_values();
    size = align_up(col_3_inner_2->length()*8, 128)/8;
    cout << "\n\nSize: " << col_3_inner_2->length() << " -> " << size << endl;
    int64_t* column_3;
    ARROW_RETURN_NOT_OK(remote_memory_pool->Allocate(size*8, (uint8_t**)&column_3));
    assert(col_3_inner_2->length() <= size);
    for (int i = 0; i < col_3_inner_2->length(); i++) {
        column_3[i] = col_3_raw[i];
    } 
    // remote_graph->time = column_3; 
    cout << column_3 << "\t [v2] Third column initialized!\n";

    ARROW_ASSIGN_OR_RAISE(r_table, CreateArrowInMemoryGraphV2(r_graph, local_memory_pool.get(), true, false));
    cout << "\n\nInitializing remote reverse memory\n";
    col_2 = static_pointer_cast<arrow::ListArray>(r_table->column(0)->chunk(0));
    col_2_inner = static_pointer_cast<arrow::UInt64Array>(col_2->values());
    col_2_raw = col_2_inner->raw_values();
    size = align_up(col_2_inner->length()*8, 128)/8;
    cout << "\n\nSize: " << col_2_inner->length() << " -> " << size << endl;
    uint64_t* column_21;
    ARROW_RETURN_NOT_OK(remote_memory_pool->Allocate(size*8, (uint8_t**)&column_21));
    assert(col_2_inner->length() <= size);
    for (int i = 0; i < col_2_inner->length(); i++) {
        column_21[i] = col_2_raw[i];
    }
    // r_remote_graph->source = column_21;
    cout << column_21 <<"\t [v2] Second column initialized!\n";

    col_3 = static_pointer_cast<arrow::ListArray>(r_table->column(1)->chunk(0));
    col_3_inner_1 = static_pointer_cast<arrow::ListArray>(col_3->values());
    col_3_inner_2 = static_pointer_cast<arrow::Int64Array>(col_3_inner_1->values());
    col_3_raw = col_3_inner_2->raw_values();
    size = align_up(col_3_inner_2->length()*8, 128)/8;
    cout << "\n\nSize: " << col_3_inner_2->length() << " -> " << size << endl;
    int64_t* column_31;
    ARROW_RETURN_NOT_OK(remote_memory_pool->Allocate(size*8, (uint8_t**)&column_31));
    assert(col_3_inner_2->length() <= size);
    for (int i = 0; i < col_3_inner_2->length(); i++) {
        column_31[i] = col_3_raw[i];
    } 
    // r_remote_graph->time = column_31; 
    cout << column_31 << "\t [v2] Third column initialized!\n";
    /********************************************************************************/

    int batch_size = BATCH_SIZE;
    int num_batches = NUMBER_BATCHES;
    int window_size = 3600 * 24;
    int total_patterns[3] = {0, 0, 0};
    int offset = 0;
    int offset_end = 0;
    vector<int32_t> sc_bins(31);
    vector<int> threads = {24, 48};
    vector<int> sg_windows = {72, 240}; 
    vector<SCPattern> patterns;
    double throughput[15][5];
    GraphManager graph_manager = GraphManager(unique_ids, local_memory_pool, remote_memory_pool);
    graph_manager.UseRemote(true);
    for(int i = 0; i< S_DATA_OFFSET; i++){
        if (i % 100 == 0)   cout << "Adding batch# " << i << endl;
        graph_manager.AddTransactionBatch(rows, batch_size, i*batch_size);
    }

    vector<u_int64_t*> remote_t;
    vector<int64_t*> remote_t_times;
    vector<u_int64_t*> remote_s;
    vector<int64_t*> remote_s_times;
    bool skip_remote_init = false;
    int r=0, c=0;
    for(auto thread: threads){
        for(auto window: sg_windows){
            c = 0;
            omp_set_num_threads(thread);
            cout << "\n*** Starting Benchmark with TW=" << window << "[h] & thread=" << thread << endl;
            for (int k = 0; k < 2; k++){
                bool using_remote;
                if(k == 0){
                    using_remote = true;
                } else{
                    using_remote = false;
                }
                total_patterns[0] = 0;
                total_patterns[1] = 0;
                total_patterns[2] = 0;
                cout << "\n\nStarting benchmark with remote[y=1/n=0]: " << using_remote << endl;
                
                GraphManager local_manager(graph_manager);
                local_manager.SetSearchWindow(window*3600);
                local_manager.UseRemote(using_remote);
                local_manager.SetSkipRemote(skip_remote_init);
                // if(skip_remote_init)    
                //     local_manager.AssignRemoteData(remote_t, remote_t_times, remote_s, remote_s_times);
                
                double t_delta[3] = {0, 0, 0};
                double temp;

                for(int i = 0; i < num_batches; i++){
                    if (i % 1000 == 0) cout << "\t*** Hybrid #Batch " << i << "/" << num_batches << endl;
                    // total_patterns[0] = 0;
                    offset = (i+S_DATA_OFFSET)*batch_size;
                    offset_end = offset + batch_size;
                    // std::cout << "\n#" << i << ": " << "transactions " << offset << " till " << offset_end << endl;
                    
                    // With GraphManager, i.e., hybrid
                    // t_start = Clock::now();
                    ARROW_RETURN_NOT_OK(local_manager.AddTransactionBatch(rows, batch_size, offset));
                    
                    t_start = Clock::now();
                    local_manager.ProcessBatch(rows, batch_size, offset, thread, &sc_bins[0], nullptr);

                    // #pragma omp parallel for shared(sc_bins)
                    // for(int j = offset; j < offset_end; j++){
                    //     local_manager.DetectScatterGather(rows[j], window*3600, &sc_bins[0]);
                    // }        
                    t_end = Clock::now();
                    for (int j = 0; j < 31; j++){
                        total_patterns[0] += sc_bins[j];
                        sc_bins[j] = 0;
                    }
                    temp = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
                    t_delta[0] += temp;
                    // std::cout << "[new] Found SC Patterns :\t" << total_patterns[0] << "\t" << temp << endl; 
                    // std::cout << "Batch #" << i << ":\t #Trans/s: " << batch_size/temp << endl;

                }
                std::cout << "*** Hybrid through put in transmissions/second:\t ";
                std::cout << (batch_size*num_batches)/t_delta[0] << endl;

                for(int i = 0; i < num_batches; i++){
                    if (i % 1000 == 0) cout << "\t*** Static C++ #Batch " << i << "/" << num_batches << endl;
                    // total_patterns[0] = 0;
                    offset = (i+S_DATA_OFFSET)*batch_size;
                    offset_end = offset + batch_size;
                    // std::cout << "\n#" << i << ": " << "transactions " << offset << " till " << offset_end << endl;
                    
                    if(!using_remote){
                        // /*  With C++ Native
                        t_start = Clock::now();
                        #pragma omp parallel for shared(patterns, sc_bins)
                        for(int j = offset; j < offset_end; j++){
                            edge e = edge{unique_ids[rows[j].from], unique_ids[rows[j].to], (long)rows[j].timestamp};
                            DetectScatterGather_V2(e, graph, r_graph, patterns, window*3600 , &sc_bins[0]);    
                        }
                        t_end = Clock::now();
                        temp = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
                        t_delta[1] += temp;
                        // total_patterns[1] = 0;
                        for (int j = 0; j < 31; j++){
                            total_patterns[1] += sc_bins[j];
                            sc_bins[j] = 0;
                        }
                        // std::cout << "[old] Found SC Patterns :\t" << total_patterns[1] << "\t"<< temp << endl; 
                        // std::cout << "Batch #" << i << ":\t #Trans/s: " << batch_size/temp << endl;
                        // */
                    }
                    
                }
                std::cout << "*** Static native C++ through put in transmissions/second:\t ";
                std::cout << (batch_size*num_batches)/t_delta[1] << endl;

                for(int i = 0; i < num_batches; i++){
                    if (i % 1000 == 0) cout << "\t*** Static Arrow #Batch " << i << "/" << num_batches << endl;
                    offset = (i+S_DATA_OFFSET)*batch_size;
                    offset_end = offset + batch_size;
                    // /* With Arrow
                    t_start = Clock::now();
                    if(!using_remote){
                        // cout << "Starting local arrow\n";
                        #pragma omp parallel for shared(patterns, sc_bins)
                        for(int j = offset; j < offset_end; j++){
                            edge e = edge{unique_ids[rows[j].from], unique_ids[rows[j].to], (long)rows[j].timestamp};
                            DetectScatterGather_V2(table, r_table, e, patterns, window*3600, &sc_bins[0], false);
                        }
                    } else {
                        // cout << "Starting remote arrow\n";
                        #pragma omp parallel for shared(patterns, sc_bins)
                        for(int j = offset; j < offset_end; j++){
                            edge e = edge{unique_ids[rows[j].from], unique_ids[rows[j].to], (long)rows[j].timestamp};
                            DetectScatterGather_V2(table, r_table, e, patterns, window*3600, &sc_bins[0], false
                            , column_2, column_3, column_21, column_31);
                        }
                    }
                   
                    t_end = Clock::now();
                    temp = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
                    t_delta[2] += temp;
                    // total_patterns[2] = 0;
                    for (int j = 0; j < 31; j++){
                        total_patterns[2] += sc_bins[j];
                        sc_bins[j] = 0;
                    }
                    // std::cout << "[old arrow] Found SC Patterns :\t" << total_patterns[2] << "\t" << temp << endl; 
                    // std::cout << "Batch #" << i << ":\t #Trans/s: " << batch_size/temp << endl;
                    // */
                }
                std::cout << "*** Static Arrow through put in transmissions/second:\t ";
                std::cout << (batch_size*num_batches)/t_delta[2] << endl;

                // assert(total_patterns[0] == total_patterns[2]);
                // assert(total_patterns[2] == total_patterns[1]);
                std::cout << "\n*** Results of Benchmark with TW=" << window << "[h] & thread=" << thread  << ", remote= "<< using_remote << endl;
                std::cout << "*** Through put in transmissions/second: \n C++ \t Arrow \t\t Hybrid\n ";
                std::cout << (batch_size*num_batches)/t_delta[1] << " \t " 
                    << (batch_size*num_batches)/t_delta[2] << " \t " << (batch_size*num_batches)/t_delta[0] << endl;
                std::cout << total_patterns[1] << ")\t(" << total_patterns[2] << ")\t(" << total_patterns[0] << endl;
                
                if(!using_remote)   throughput[r][c++] = (batch_size*num_batches)/t_delta[1];  
                throughput[r][c++] = (batch_size*num_batches)/t_delta[2];
                throughput[r][c++] = (batch_size*num_batches)/t_delta[0];  
                if(using_remote){
                    skip_remote_init = true;
                }
                if(skip_remote_init)
                    local_manager.MoveRemoteData(remote_t, remote_t_times, remote_s, remote_s_times);
            }
            r++;
        }
    }
    
    // FloatArrayToCsv(&throughput[0][0], 6, 5, "HI-Medium-throughput.csv");

    ARROW_RETURN_NOT_OK(waitFor(STATE_REMOTE_INIT_DONE));
    // orc.PrintConfig();
    ARROW_RETURN_NOT_OK(waitFor(STATE_POST_INIT));

    ARROW_RETURN_NOT_OK(waitFor(STATE_FILL1_DONE));

    ARROW_RETURN_NOT_OK(waitFor(STATE_FILL1_DONEWAIT));

    ARROW_RETURN_NOT_OK(waitFor(STATE_FILL3_DONE));

    ARROW_RETURN_NOT_OK(waitFor(STATE_PRE_PROG_END));
    ARROW_RETURN_NOT_OK(waitFor(STATE_PROG_DONE));
    ARROW_RETURN_NOT_OK(orc.ShutdownServer());

    return arrow::Status::OK();
}


arrow::Status TestGraphManagerLocal()
{
    auto arrowBuildInfo = arrow::GetBuildInfo();

    std::cout << "Arrow version=" << arrowBuildInfo.version_string << std::endl;
    arrow::Orchestrator orc;
    std::cout << "Number of OMP Threads: " << omp_get_num_threads() << endl;

    // fp03
    ARROW_RETURN_NOT_OK(orc.AddDeviceLocal(
    0, true, "0.0.0.0:6000",
    (void*)0x900000000000, 31UL*1024*1024*1024));
    ARROW_RETURN_NOT_OK(orc.MapDevice(0));

    ARROW_RETURN_NOT_OK(orc.InitializeServer());

    orc.PrintConfig();

    ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::tf_device> dev, orc.GetDevice(0));
    std::shared_ptr<arrow::MemoryPool> local_memory_pool = dev->memory_pool;

    TimePoint t_start, t_end;
    double t_test;
    // Data is read locally
    vector<string> columns;
    vector<row> rows;
    unordered_map<u_int64_t, u_int64_t> unique_ids;
    std::cout << "Started reading data!\n";

    // string file_name = "../LI-Small-ordered.csv";
    string file_name = "../HI-Medium-Full-ordered.csv";
    // string file_name = "../LI-Large-ordered.csv";
    readCSV(file_name, true, columns, rows);
    std::cout << "Finished reading data! " << file_name << "\n";
    u_int64_t num_accounts = CreateUniqueId(rows, unique_ids, false);

    GraphManager graph_manager(unique_ids, local_memory_pool);

    int batch_size = BATCH_SIZE;
    int num_batches = NUMBER_BATCHES;
    int window_size = 3600 * 24;
    int total_patterns[3] = {0, 0, 0};
    int offset = 0;
    int offset_end = 0;
    vector<int32_t> sc_bins(31);
    vector<int> threads = {4, 12, 24, 48};
    vector<int> sg_windows = {72, 240}; 
    vector<SCPattern> patterns;
    double throughput[15][5];
     
    int temp1=0, temp2=0;
    int i = 0;
    while(true)
    {
        temp2 = std::min(batch_size, (int)rows.size()-temp1);
        graph_manager.AddTransactionBatch(rows, temp2, temp1);
        temp1 += batch_size;
        if (temp1 >= rows.size()){
            std::cout << "#transactions added: " << temp1 << " - last batch size: " << temp2 << endl;
            break;
        }    
    }


    // int r=0, c=0;
    for(auto window: sg_windows){
        for(auto thread: threads){
            // c = 0;
            omp_set_num_threads(thread);
            std::cout << "\n*** Starting Benchmark with TW=" << window << "[h] & thread=" << thread << endl;
                
            total_patterns[0] = 0;
            
            GraphManager local_manager(graph_manager);
            local_manager.SetSearchWindow(window*3600);
            local_manager.UseRemote(false);
            local_manager.SetSkipRemote(true);
            
            double t_delta[3] = {0, 0, 0};
            double temp;

            for(int i = 0; i < 1; i++){
                if (i % 1000 == 0) std::cout << "\t*** Hybrid #Batch " << i << "/" << num_batches << endl;
                // total_patterns[0] = 0;
                offset = (i+S_DATA_OFFSET)*batch_size;
                offset_end = offset + batch_size;
                // std::cout << "\n#" << i << ": " << "transactions " << offset << " till " << offset_end << endl;
                
                // With GraphManager, i.e., hybrid
                
                t_start = Clock::now();
                local_manager.ProcessBatch(rows, batch_size*num_batches, offset, thread, sc_bins.data(), nullptr);

                // #pragma omp parallel for shared(sc_bins)
                // for(int j = offset; j < offset_end; j++){
                //     local_manager.DetectScatterGather(rows[j], window*3600, &sc_bins[0]);
                // }        
                t_end = Clock::now();
                for (int j = 0; j < 31; j++){
                    total_patterns[0] += sc_bins[j];
                    sc_bins[j] = 0;
                }
                temp = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
                t_delta[0] += temp;
                // std::cout << "[new] Found SC Patterns :\t" << total_patterns[0] << "\t" << temp << endl; 
                // std::cout << "Batch #" << i << ":\t #Trans/s: " << batch_size/temp << endl;

            }

            // assert(total_patterns[0] == total_patterns[2]);
            // assert(total_patterns[2] == total_patterns[1]);
            std::cout << "\n*** Results of Benchmark with TW=" << window << "[h] & thread=" << thread << endl;
            std::cout << "*** Through put in transmissions/second:\n ";
            std::cout << (batch_size*num_batches)/t_delta[0] << endl;
            
            // if(!using_remote)   throughput[r][c++] = (batch_size*num_batches)/t_delta[1];  
            // throughput[r][c++] = (batch_size*num_batches)/t_delta[2];
            // throughput[r][c++] = (batch_size*num_batches)/t_delta[0];  
            // if(using_remote){
            //     skip_remote_init = true;
            // }
            // if(skip_remote_init)
            //     local_manager.MoveRemoteData(remote_t, remote_t_times, remote_s, remote_s_times);
            
            // r++;
        }
    }
    
    // FloatArrayToCsv(&throughput[0][0], 6, 5, "HI-Medium-throughput.csv");

    ARROW_RETURN_NOT_OK(orc.ShutdownServer());

    return arrow::Status::OK();
}


arrow::Status TestGraphManagerCELocal()
{

    auto arrowBuildInfo = arrow::GetBuildInfo();

    std::cout << "Arrow version=" << arrowBuildInfo.version_string << std::endl;
    arrow::Orchestrator orc;
    std::cout << "Number of OMP Threads: " << omp_get_num_threads() << endl;

    // fp03
    ARROW_RETURN_NOT_OK(orc.AddDeviceLocal(
    0, true, "0.0.0.0:6000",
    (void*)0x900000000000, 31UL*1024*1024*1024));
    ARROW_RETURN_NOT_OK(orc.MapDevice(0));

    ARROW_RETURN_NOT_OK(orc.InitializeServer());

    orc.PrintConfig();

    ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::tf_device> dev, orc.GetDevice(0));
    std::shared_ptr<arrow::MemoryPool> local_memory_pool = dev->memory_pool;

    TimePoint t_start, t_end;
    double t_test;
    // Data is read locally
    vector<string> columns;
    vector<row> rows;
    unordered_map<u_int64_t, u_int64_t> unique_ids;
    std::cout << "Started reading data!\n";

    // string file_name = "../LI-Small-ordered.csv";
    string file_name = "../HI-Medium-Full-ordered.csv";
    // string file_name = "../LI-Large-ordered.csv";
    readCSV(file_name, true, columns, rows);
    std::cout << "Finished reading data! " << file_name << "\n";
    u_int64_t num_accounts = CreateUniqueId(rows, unique_ids, false);

    vector<unordered_map<u_int64_t, vector<long> >> graph(num_accounts);
    CreateInMemoryGraph(rows, unique_ids, graph);
    vector<unordered_map<u_int64_t, vector<long> >> r_graph(num_accounts);
    CreateReverseInMemoryGraph(rows, unique_ids, r_graph);
    
    std::shared_ptr<arrow::Table> table, r_table;
    ARROW_ASSIGN_OR_RAISE(table, CreateArrowInMemoryGraphV2(graph, local_memory_pool.get(), false, false));
    
    ARROW_ASSIGN_OR_RAISE(r_table, CreateArrowInMemoryGraphV2(r_graph, local_memory_pool.get(), true, false));
    
    GraphManager graph_manager(unique_ids, local_memory_pool);

    int batch_size = BATCH_SIZE;
    int num_batches = NUMBER_BATCHES;
    int window_size = 3600 * 24;
    int total_patterns[3] = {0, 0, 0};
    int offset = S_DATA_OFFSET;
    int offset_end = 0;
    vector<int32_t> bins(31);
    vector<int> threads = {4, 12, 24, 48};
    vector<int> windows = {240, 72, 24}; 
    vector<SCPattern> patterns;
    double throughput[12][3];
     
    int temp1=0, temp2=0;
    int i = 0;
    while(true)
    {
        temp2 = std::min(batch_size, (int)rows.size()-temp1);
        graph_manager.AddTransactionBatch(rows, temp2, temp1);
        temp1 += batch_size;
        if (temp1 >= rows.size()){
            std::cout << "#transactions added: " << temp1 << " - last batch size: " << temp2 << endl;
            break;
        }    
    }

    // for(int i = 0; i < S_DATA_OFFSET; i++){
    //     t_start = Clock::now();
    //     ARROW_RETURN_NOT_OK(graph_manager.AddTransactionBatch(rows, batch_size, i*batch_size));
    //     t_end = Clock::now();
    //     // temp = std::chrono::duration<double, std::milli>(t_end-t_start).count()/1000;
    //     // t_delta[0] += temp;
    //     // if(i % 100 == 0)
    //     //     cout << "Added batch #" << i << " to the GraphManager in " << temp << " s\n";
    // }

    int r=0, c=0;
    for(auto window: windows){
        for(auto thread: threads){
            c = 0;
            omp_set_num_threads(thread);
            std::cout << "\n*** Starting CE Benchmark with TW=" << window << "[h] & thread=" << thread << endl;
                
            total_patterns[0] = 0;
            total_patterns[1] = 0;
            total_patterns[2] = 0;
            
            GraphManager local_manager(graph_manager);
            local_manager.SetSearchWindow(window*3600);
            local_manager.UseRemote(false);
            local_manager.SetSkipRemote(true);
            
            double t_delta[3] = {0, 0, 0};
            double temp;

            // vector<unordered_set<u_int64_t>> h(unique_ids.size(), unordered_set<u_int64_t>());

            for(int i = 0; i < num_batches; i++){
                if (i % 1000 == 0) std::cout << "\t*** Hybrid #Batch " << i << "/" << num_batches << endl;
                // total_patterns[0] = 0;
                offset = (i+S_DATA_OFFSET)*batch_size;
                offset_end = offset + batch_size;
                // std::cout << "\n#" << i << ": " << "transactions " << offset << " till " << offset_end << endl;
                vector<u_int64_t> path;      

                // With GraphManager, i.e., hybrid
                
                t_start = Clock::now();
                #pragma omp parallel
                #pragma omp single
                {
                    #pragma omp taskloop shared(bins, rows) firstprivate(path) \
                        grainsize(16)
                    for(int j = offset; j < offset_end; j++){
                        local_manager.DetectCycleOffline(rows[j], window*3600, path, 10, bins.data());
                        path.clear();
                    }
                    // #pragma omp taskwait  
                } 

                // #pragma omp parallel for shared(sc_bins)
                // for(int j = offset; j < offset_end; j++){
                //     local_manager.DetectScatterGather(rows[j], window*3600, &sc_bins[0]);
                // }        
                t_end = Clock::now();
                for (int j = 0; j < 11; j++){
                    total_patterns[0] += bins[j];
                    bins[j] = 0;
                }
                temp = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
                t_delta[0] += temp;
                // std::cout << "[new] Found SC Patterns :\t" << total_patterns[0] << "\t" << temp << endl; 
                // std::cout << "Batch #" << i << ":\t #Trans/s: " << batch_size/temp << endl;

            }
            
            for (int i = 0; i < num_batches; i++){
                vector<u_int64_t> path;      
                // vector<unordered_set<u_int64_t>> h(unique_ids.size(), unordered_set<u_int64_t>());
                vector<vector<u_int64_t>> cycles;
                vector<int32_t> bins1(11), bins2(11);
                // ARROW_RETURN_NOT_OK(local_manager.AddTransactionBatch(rows, batch_size, (i+offset)*batch_size));
                // local_manager.SetSearchWindow(window * 3600);
                // /*
                t_start = Clock::now();
                #pragma omp parallel for shared(cycles, bins) firstprivate(path)
                for(int j = (i+S_DATA_OFFSET)*batch_size; j < (i+S_DATA_OFFSET+1)*batch_size; j++){
                    edge e = edge{unique_ids[rows[j].from], unique_ids[rows[j].to], (long)rows[j].timestamp};
                    path.push_back(e.from);
                    path.push_back(e.to);
                    int temp = FindCycle(graph, 10, path, cycles, 0, e.time, window * 3600
                    , bins.data()
                    );
                    path.clear();
                }
                t_end = Clock::now();
                t_delta[1] += std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
                
                for (int j = 0; j < 11; j++){
                    total_patterns[1] += bins[j];
                    bins[j] = 0;
                }

                // cout << "[old] Found cycles:\t\t" << total_patterns[1] << "\t"<< t_delta << endl; 
                // cout << "Batch #" << i << ":\t #Trans/s: " << batch_size/t_delta << endl;
                // */
            }

            for (int i = 0; i < num_batches; i++){
                vector<u_int64_t> path;      
                // vector<unordered_set<u_int64_t>> h(unique_ids.size(), unordered_set<u_int64_t>());
                vector<vector<u_int64_t>> cycles;
                // /*
                t_start = Clock::now();
                #pragma omp parallel for shared(cycles, bins) firstprivate(path)
                for(int j = (i+S_DATA_OFFSET)*batch_size; j < (i+S_DATA_OFFSET+1)*batch_size; j++){
                    edge e = edge{unique_ids[rows[j].from], unique_ids[rows[j].to], (long)rows[j].timestamp};
                    path.push_back(e.from);
                    path.push_back(e.to);
                    int temp_v1 = FindCycle_V2(table.get(), 10, path, cycles, 0, e.time, window * 3600
                        , bins.data()
                        );
                    path.clear();
                }
                t_end = Clock::now();
                t_delta[2] += std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
                for (int j = 0; j < 11; j++){
                    total_patterns[2] += bins[j];
                    bins[j] = 0;
                }
                // cout << "[old arrow] Found cycles:\t" << total_patterns[2] << "\t" << t_delta << endl; 
                // cout << "Batch #" << i << ":\t #Trans/s: " << batch_size/t_delta << endl;
                // */
                
            }
            cout << "Static Arrow done\n";

            std::cout << "\n*** Results of Benchmark with TW=" << window << "[h] & thread=" << thread << endl;
            std::cout << "*** Through put in transmissions/second:\n hybrid \t\tarrow\t\tNative C++\n";
            std::cout << (batch_size*num_batches)/t_delta[0] << "\t\t" << (batch_size*num_batches)/t_delta[2] 
                << "\t\t" << (batch_size*num_batches)/t_delta[1]<< endl;
            std::cout << t_delta[0] << "[s]\t" << t_delta[2] << "[s]\t\t" << t_delta[1] << endl;
            
            assert(total_patterns[0] == total_patterns[2]);
            assert(total_patterns[2] == total_patterns[1]);
            // if(!using_remote)   throughput[r][c++] = (batch_size*num_batches)/t_delta[1];  
            throughput[r][c++] = (batch_size*num_batches)/t_delta[2];
            throughput[r][c++] = (batch_size*num_batches)/t_delta[0];  
            // if(using_remote){
            //     skip_remote_init = true;
            // }
            // if(skip_remote_init)
            //     local_manager.MoveRemoteData(remote_t, remote_t_times, remote_s, remote_s_times);
            
            r++;
        }
    }
    
    // FloatArrayToCsv(&throughput[0][0], 12, 3, "HI-Medium-throughput.csv");

    ARROW_RETURN_NOT_OK(orc.ShutdownServer());

    return arrow::Status::OK();
}

arrow::Status BenchmarkGraphManager()
{
    cout << "Benchmarking GraphManager on HPI\n\n";

    auto arrowBuildInfo = arrow::GetBuildInfo();

    std::cout << "Arrow version=" << arrowBuildInfo.version_string << std::endl;
    arrow::Orchestrator orc;
    std::cout << "Number of OMP Threads: " << omp_get_num_threads() << endl;

    // fp03
    ARROW_RETURN_NOT_OK(orc.AddDeviceLocal(
    0, true, "0.0.0.0:6000",
    (void*)0x900000000000, 31UL*1024*1024*1024));
    ARROW_RETURN_NOT_OK(orc.MapDevice(0));

    // fp04
    ARROW_RETURN_NOT_OK(orc.AddDeviceFile(
    1, false, "172.20.26.88:6001",
    (void*)0xB00000000000, 31UL*1024*1024*1024, std::string("/dev/mishmem-s1")
    ));
    ARROW_RETURN_NOT_OK(orc.MapDevice(1));

    ARROW_RETURN_NOT_OK(orc.InitializeServer());
    orc.WaitAllDevicesOnline();

    orc.PrintConfig();

    ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::tf_device> dev, orc.GetDevice(0));
    std::shared_ptr<arrow::MemoryPool> local_memory_pool = dev->memory_pool;
    ARROW_ASSIGN_OR_RAISE(shared_ptr<arrow::tf_device> dev_remote, orc.GetDevice(1));
    std::shared_ptr<arrow::MemoryPool> remote_memory_pool = dev_remote->memory_pool;


    ARROW_RETURN_NOT_OK(waitFor(STATE_LOCAL_INIT_DONE));

    // Data is read locally
    vector<string> columns;
    vector<row> rows;
    unordered_map<u_int64_t, u_int64_t> uniqueId;
    cout << "Started reading data!\n";

    string file_name = "../LI-Small-ordered.csv";
    readCSV(file_name, true, columns, rows);
    cout << "Finished reading data! " << file_name << "\n";
    u_int64_t num_accounts = CreateUniqueId(rows, uniqueId, false);
    vector<unordered_map<u_int64_t, vector<long> >> graph(num_accounts);
    CreateInMemoryGraph(rows, uniqueId, graph);

    vector<unordered_map<u_int64_t, vector<long> >> r_graph(num_accounts);
    CreateReverseInMemoryGraph(rows, uniqueId, r_graph);

    TimePoint t_start, t_end;
    // double t_delta[BATCH_SIZE];
    double t_delta;

    int batch_size = BATCH_SIZE;
    int num_threads[5] = {1, 4, 12, 24, 48};
    int sg_windows[4] = {72, 240};
    int total = 0;
    int offset = 198;
    int offset_end = 0;
    vector<int32_t> sc_bins(31);

    GraphManager graph_manager = GraphManager(rows, uniqueId, batch_size, local_memory_pool, remote_memory_pool);

    for(int m = 0; m < NUMBER_SG_WINDOWS; m++){         // thread
        cout << "#threads being used: " << num_threads[m];
        for(int n = 0; n < 4; n++){                     // window size
            cout << " with search window size of " << sg_windows[n] << "[h]\n";
            for(int k = 0; k < NUMBER_BATCHES; k++){    // batch
                double total_time = 0;
                for(int i = 0; i < batch_size; i++){    // transaction
                    cout << "\n#" << i << ": " << "transactions " << i* batch_size << " till " << (i+1)*batch_size << endl;
                    total = 0;
                    offset = i*batch_size;
                    offset_end = offset + batch_size;
                    graph_manager.SetSearchWindow(sg_windows[n]*3600);
                    t_start = Clock::now();
                    ARROW_RETURN_NOT_OK(graph_manager.AddTransactionBatch(rows, batch_size, offset));
                    // #pragma omp parallel for shared(sc_bins)
                    // for(int j = offset; j < offset_end; j++){
                    //     graph_manager.DetectScatterGather(rows[j], sg_windows[n]*3600, &sc_bins[0]);
                    // }        
                    graph_manager.ProcessBatch(rows, batch_size, offset, num_threads[m], sc_bins.data(), nullptr);
                    t_end = Clock::now();
                    
                    for (int j = 0; j < 31; j++){
                        total += sc_bins[j];
                        sc_bins[j] = 0;
                    }
                    t_delta = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
                    total_time += t_delta;
                    cout << "[new] Found SC Patterns :\t" << total << "\t" << t_delta << endl;
                }
                cout << "Batch #" << k << ":\t #Trans/s: " << batch_size/total_time << endl;
            }
        }
    }

    cout << "***** \t GraphManager benchmark finished successfully! \t*****\n";

    ARROW_RETURN_NOT_OK(waitFor(STATE_REMOTE_INIT_DONE));
    // orc.PrintConfig();
    ARROW_RETURN_NOT_OK(waitFor(STATE_POST_INIT));

    ARROW_RETURN_NOT_OK(waitFor(STATE_FILL1_DONE));

    ARROW_RETURN_NOT_OK(waitFor(STATE_FILL1_DONEWAIT));

    ARROW_RETURN_NOT_OK(waitFor(STATE_FILL3_DONE));

    ARROW_RETURN_NOT_OK(waitFor(STATE_PRE_PROG_END));
    ARROW_RETURN_NOT_OK(waitFor(STATE_PROG_DONE));
    ARROW_RETURN_NOT_OK(orc.ShutdownServer());

    return arrow::Status::OK();
}