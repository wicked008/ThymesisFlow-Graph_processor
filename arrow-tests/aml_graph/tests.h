#pragma once

#include <arrow/api.h>
#include <arrow/io/api.h>
#include <arrow/result.h>
#include <arrow/compute/api.h>
#include <arrow/compute/api.h>

#include "graph_helper.h"
#include "graph_helper_arrow.h"
#include "GraphManager.h"

#include <chrono>

#include "common.h"

using Clock = std::chrono::high_resolution_clock;
using TimePoint = std::chrono::time_point<Clock>;

#define TEST_SG false
#define TEST_CE true
#define OFFSET_SMALL 1980 // 10000 // 1980  //offset in bathces of 10 * 2048

#define BATCH_SIZE 2048
#define NUMBER_BATCHES 2479 // 15575 // 2479 // 2980
#define NUMBER_SG_WINDOWS 4
#define NUMBER_CE_WINDOWS 3
#define S_DATA_OFFSET 0 // 10000 //5000 // 50000

arrow::Status BenchmarkScatterGather(vector<row>& rows, int batch_size
    , int num_batches , vector<int> num_threads , vector<int> window_sizes
    , GraphManager* manager
    , vector<unordered_map<u_int64_t, vector<long>>>& graph
    , vector<unordered_map<u_int64_t, vector<long>>>& r_graph
    , shared_ptr<arrow::Table> table 
    , shared_ptr<arrow::Table> r_table
    , unordered_map<u_int64_t, u_int64_t> unique_ids
    , int offset
);

arrow::Status BenchmarkCycleEnum(vector<row>& rows, int batch_size
    , int num_batches , vector<int> num_threads , vector<int> window_sizes
    , GraphManager* manager
    , vector<unordered_map<u_int64_t, vector<long>>>& graph
    , shared_ptr<arrow::Table> table 
    , unordered_map<u_int64_t, u_int64_t> unique_ids
    , int offset
);

arrow::Status TestGraphManager()
{
    cout << "testing graph manager class\n";

 	arrow::Orchestrator orc;
    ARROW_RETURN_NOT_OK(orc.AddDeviceLocal(
        0, true, "127.0.0.1:6000",
        (void*)0x710000000000, 8UL*1024*1024*1024));

    ARROW_RETURN_NOT_OK(orc.InitializeServer());
    ARROW_RETURN_NOT_OK(orc.MapDevice(0));

	ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::tf_device> dev, orc.GetDevice(0));
	std::shared_ptr<arrow::MemoryPool> local_memory_pool = dev->memory_pool;

    vector<string> columns;
    vector<row> rows;
    unordered_map<u_int64_t, u_int64_t> uniqueId;
    // string file_name = "../test.txt";  
    // string file_name = "../test copy.txt";  
    // string file_name = "../test_c.txt";
    // readCSV(file_name, false, columns, rows);
    string file_name = "../datasets/LI-Small-ordered.csv";
    // string file_name = "../datasets/HI-Medium-Full-ordered.csv";
    // string file_name = "../datasets/HI-Large-ordered.csv";
    readCSV(file_name, true, columns, rows);
    u_int64_t num_accounts = CreateUniqueId(rows, uniqueId, false);
    cout << "second manager\n";
    int batch_size = 2048;
    int num_batches = 100;
    GraphManager manager = GraphManager(uniqueId, local_memory_pool);

    vector<unordered_map<u_int64_t, vector<long> >> graph(num_accounts);
    CreateInMemoryGraph(rows, uniqueId, graph);
    vector<unordered_map<u_int64_t, vector<long> >> r_graph(num_accounts);
    CreateReverseInMemoryGraph(rows, uniqueId, r_graph);
    vector<SCPattern> patterns_2;

    std::shared_ptr<arrow::Table> table, r_table;
    ARROW_ASSIGN_OR_RAISE(table, CreateArrowInMemoryGraphV2(graph, local_memory_pool.get(), false, false));
    std::cout << "Finished intialiazing both versions of graph!\n\n";

    ARROW_ASSIGN_OR_RAISE(r_table, CreateArrowInMemoryGraphV2(r_graph, local_memory_pool.get(), true, false));
    std::cout << "Finished intialiazing both versions of REVERSE graph!\n\n";
    
    vector<int32_t> sc_bins(31);
    vector<int32_t> sc_bins_2(31);

    // manager2.PrintGraphs();
    // manager2.PrintBuffers();
    
    vector<int> threads = {4, 12};
    if(TEST_SG){
        vector<int> sg_windows = {24, 72, 240}; 


        // for(int i = 1; i < OFFSET_SMALL; i++){
        //     if(i % 20 == 0)     cout << "Added batch #" << i << " to the GraphManager\n";
        //     ARROW_RETURN_NOT_OK(manager.AddTransactionBatch(rows, batch_size, i*batch_size));
        // }
        ARROW_RETURN_NOT_OK(BenchmarkScatterGather(rows, batch_size, num_batches, threads, sg_windows
            , &manager, graph, r_graph, table, r_table, uniqueId, OFFSET_SMALL));
    }

    if(TEST_CE){
        vector<int> ce_windows = {72, 240}; 
        GraphManager manager2 = GraphManager(uniqueId, local_memory_pool);
        BenchmarkCycleEnum(rows, batch_size, num_batches, threads, ce_windows, &manager2, graph, table, uniqueId, OFFSET_SMALL);
    }

    // manager2.CreateArrowGraph(local_memory_pool.get(), true);
    // manager2.PrintArrowSize();
    // cout << "Adding same shit again\n";
    // manager2.CreateArrowGraph(local_memory_pool.get(), true);
    // manager2.PrintArrowSize();

    // shared_ptr<arrow::Table> table, r_table;
    // ARROW_ASSIGN_OR_RAISE(table, CreateArrowInMemoryGraphV2(manager2.GetGraph(), local_memory_pool.get(), false, true));

    // ARROW_ASSIGN_OR_RAISE(r_table, CreateArrowInMemoryGraphV2(manager2.GetGraph(), local_memory_pool.get(), true, true));

    return arrow::Status::OK();
}

arrow::Status BenchmarkScatterGather(vector<row>& rows, int batch_size
    , int num_batches , vector<int> num_threads , vector<int> window_sizes
    , GraphManager* manager
    , vector<unordered_map<u_int64_t, vector<long>>>& graph
    , vector<unordered_map<u_int64_t, vector<long>>>& r_graph
    , shared_ptr<arrow::Table> table 
    , shared_ptr<arrow::Table> r_table
    , unordered_map<u_int64_t, u_int64_t> unique_ids
    , int offset
)
{
    // omp_set_max_active_levels(2);
    vector<SCPattern> patterns, patterns_2;
    vector<int32_t> sc_bins(31);
    TimePoint t_start, t_end;
    double t_delta[3] = {0, 0, 0};
    double temp;
    // for(int i = 0; i < offset; i++){
    //     t_start = Clock::now();
    //     ARROW_RETURN_NOT_OK(manager->AddTransactionBatch(rows, batch_size, i*batch_size));
    //     t_end = Clock::now();
    //     temp = std::chrono::duration<double, std::milli>(t_end-t_start).count()/1000;
    //     t_delta[0] += temp;
    //     if(i % 1000 == 0)
    //         cout << "Added batch #" << i << " to the GraphManager in " << temp << " s\n";
    // }
    // cout << "Added " << offset << " batches, avg time/batch: " << t_delta[0]/(offset) << endl;

    int temp1=0, temp2=0;
    int i = 0;
    while(true)
    {
        temp2 = std::min(batch_size, (int)rows.size()-temp1);
        manager->AddTransactionBatch(rows, temp2, temp1);
        if(i++ % 1000 == 0)
            cout << "Added batch #" << i << " to the GraphManager in " << temp << " s\n";
        temp1 += batch_size;
        if (temp1 >= rows.size()){
            cout << "#transactions added: " << temp1 << " - last batch size: " << temp2 << endl;
            break;
        }    
    }
    // return arrow::Status::OK();

    for(auto window: window_sizes){
        for(auto thread: num_threads){
            int total_patterns[3] = {0, 0, 0};
            omp_set_num_threads(thread);
            cout << "\n*** Starting Benchmark with TW=" << window << "[h] & thread=" << thread << endl;
            // vector<unordered_map<u_int64_t, vector<long>>> local_graph, local_r_graph;
            // t_start = Clock::now();
            // CreateInMemoryGraph(rows, unique_ids, local_graph);
            // CreateReverseInMemoryGraph(rows, unique_ids, local_r_graph);
            // t_end = Clock::now();
            t_start = Clock::now();
            GraphManager local_manager(*manager);
            t_end = Clock::now();
            temp = std::chrono::duration<double, std::milli>(t_end-t_start).count()/1000;
            cout << "Time took for copying graph manager: " << temp << endl;

            local_manager.SetSearchWindow(window*3600);
            t_delta[0] = 0;
            t_delta[1] = 0;
            t_delta[2] = 0;
            int offset_s = 0;
            int offset_e = 0;
            for (int i = 0; i < num_batches; i++){
                // total_patterns[0] = 0;
                offset_s = (i + offset) * batch_size;
                offset_e = offset_s + batch_size;

                // /*
                // t_start = Clock::now();
                local_manager.SetSearchWindow(window*3600);
                
                // ARROW_RETURN_NOT_OK(local_manager.AddTransactionBatch(rows, batch_size, offset_s));
                t_start = Clock::now();

                // cout << "thrteads: " << omp_get_num_threads() << endl;
                local_manager.ProcessBatch(rows, batch_size, offset_s, thread, &sc_bins[0], nullptr);    
                // #pragma omp parallel for shared(sc_bins)
                // for(int j = offset_s; j < offset_e; j++){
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
                // std::cout << "[hybrid] " << ":\t #Trans/s: " << batch_size/temp << endl;
                // */
                // for (int k = 0; k < local_manager.cache_count.size(); ++k)
                // {
                //     cout << k << " Cache size build up: " << local_manager.cache_count[k].size() << endl;
                // }
                // cout << "Cache repeat hits per bank id:\n";
                // cout << "\tBank id: \t\tNumber hits\n"; 
                // for(auto &t: local_manager.cache_count)
                // {
                //     // for (auto &t1: t){
                //     //     cout << "\t" << t1.first << "\t\t" << t1.second << endl;
                //     // }
                //     t.clear();
                // }
                // local_manager.cache_count.clear();
            }
            cout << "Transactions processed: " << num_batches * batch_size << endl;
            cout << " Cache hit / (hit+miss)\t\t" << local_manager.cache_hit << "/" << 
                local_manager.cache_miss+local_manager.cache_hit << endl;
            cout << "Hit percentage: " << (double)local_manager.cache_hit/(double)(local_manager.cache_hit+local_manager.cache_miss) << endl;

            // for (int i = 0; i < num_batches; i++){
            //     offset_s = (i + offset) * batch_size;
            //     offset_e = offset_s + batch_size;
            //     // /*
            //     t_start = Clock::now();
            //     #pragma omp parallel for shared(sc_bins, graph, r_graph, table, r_table) \
            //         firstprivate(patterns, patterns_2, total_patterns)
            //     for(int j = offset_s; j < offset_e; j++){

            //         vector<int32_t> sc_bins1(31);
            //         vector<int32_t> sc_bins2(31);
            //         vector<int32_t> sc_bins3(31);
            //         bool debug = false;
            //         // if (j == 2265088)   debug = true;
            //         edge e = edge{unique_ids[rows[j].from], unique_ids[rows[j].to], (long)rows[j].timestamp};
            //         DetectScatterGather_V2(e, graph, r_graph, patterns, window*3600 , sc_bins.data(), debug);    
            //         // DetectScatterGather_V2(table, r_table, e, patterns_2, window*3600, sc_bins2.data(), debug);
            //         // manager->DetectScatterGatherOffline(rows[j], window*3600, sc_bins3.data());
            //         // if(patterns.size() != patterns_2.size()) cout<< "Fail at index: " << j << endl;
            //         // assert(patterns_2.size() == patterns.size());
            //         // patterns.clear();
            //         // patterns_2.clear();
            //         // for (int k = 0; k < 31; k++){
            //             // total_patterns[0] += sc_bins1[k];
            //             // total_patterns[1] += sc_bins2[k];
            //             // total_patterns[2] += sc_bins3[k];
            //         // }
            //         // assert(total_patterns[0] == total_patterns[1]);
            //         // assert(total_patterns[0] == total_patterns[2]);
            //         // total_patterns[0] = 0;
            //         // total_patterns[1] = 0;
            //         // total_patterns[2] = 0;
            //     }
            //     t_end = Clock::now();
            //     temp = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
            //     t_delta[1] += temp;
            //     // total_patterns[1] = 0;
            //     for (int j = 0; j < 31; j++){
            //         total_patterns[1] += sc_bins[j];
            //         sc_bins[j] = 0;
            //     }
            //     // cout << "[old] Found SC Patterns :\t" << total_patterns[1] << "\t"<< temp << endl; 
            //     // cout << "[native C++] " << ":\t #Trans/s: " << batch_size/temp << endl;
            //     // */
            // }

            for (int i = 0; i < num_batches; i++){
                // total_patterns[0] = 0;
                offset_s = (i + offset) * batch_size;
                offset_e = offset_s + batch_size;
                // /*
                t_start = Clock::now();
                #pragma omp parallel for shared(patterns, sc_bins)
                for(int j = offset_s; j < offset_e; j++){
                    edge e = edge{unique_ids[rows[j].from], unique_ids[rows[j].to], (long)rows[j].timestamp};
                    DetectScatterGather_V2(table, r_table, e, patterns_2, window*3600, &sc_bins[0]);
                }
                t_end = Clock::now();
                temp = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
                t_delta[2] += temp;
                // total_patterns[2] = 0;
                for (int j = 0; j < 31; j++){
                    total_patterns[2] += sc_bins[j];
                    sc_bins[j] = 0;
                }
                patterns_2.clear();
                // std::cout << "[old arrow] Found SC Patterns :\t" << total_patterns[2] << "\t" << temp << endl; 
                // std::cout << "[arrow] " << ":\t #Trans/s: " << batch_size/temp << endl;
                // */
            }
            
            cout << "\n*** Results of Benchmark with TW=" << window << "[h] & thread=" << thread << endl;
            std::cout << "[new] Found SC Patterns :\t" << total_patterns[0] << endl; 
            cout << "[old] Found SC Patterns :\t" << total_patterns[1] << endl; 
            std::cout << "[old arrow] Found SC Patterns :\t" << total_patterns[2] << endl; 
            std::cout << "*** Through put in transmissions/second: \n C++ \t Arrow \t\t Hybrid\n ";
            std::cout << (batch_size*num_batches)/t_delta[1] << " \t " 
                << (batch_size*num_batches)/t_delta[2] << " \t " << (batch_size*num_batches)/t_delta[0] << endl;
            // assert(total_patterns[0] == total_patterns[2]);
            // assert(total_patterns[0] == total_patterns[1]);
        }
    }
    return arrow::Status::OK();
}


arrow::Status BenchmarkCycleEnum(vector<row>& rows, int batch_size
    , int num_batches , vector<int> num_threads , vector<int> window_sizes
    , GraphManager* manager
    , vector<unordered_map<u_int64_t, vector<long>>>& graph
    , shared_ptr<arrow::Table> table 
    , unordered_map<u_int64_t, u_int64_t> unique_ids
    , int offset
)
{
    vector<int32_t> ce_bins(11);
    vector<int32_t> ce_bins1(11);
    TimePoint t_start, t_end;
    int total_patterns[3];
    double t_delta[3];
    // for(int i = 0; i < offset; i++){
    //     t_start = Clock::now();
    //     ARROW_RETURN_NOT_OK(manager->AddTransactionBatch(rows, batch_size, i*batch_size));
    //     t_end = Clock::now();
    //     // temp = std::chrono::duration<double, std::milli>(t_end-t_start).count()/1000;
    //     // t_delta[0] += temp;
    //     // if(i % 100 == 0)
    //     //     cout << "Added batch #" << i << " to the GraphManager in " << temp << " s\n";
    // }
    int temp1=0, temp2=0;
    int i = 0;
    while(true)
    {
        temp2 = std::min(batch_size, (int)rows.size()-temp1);
        manager->AddTransactionBatch(rows, temp2, temp1);
        // if(i++ % 1000 == 0)
        //     cout << "Added batch #" << i << " to the GraphManager in " << temp << " s\n";
        temp1 += batch_size;
        if (temp1 >= rows.size()){
            cout << "#transactions added: " << temp1 << " - last batch size: " << temp2 << endl;
            break;
        }    
    }
    for(auto window: window_sizes){
        for(auto thread: num_threads){
            omp_set_num_threads(thread);
            
            GraphManager local_manager(*manager);
            local_manager.SetSearchWindow(window * 3600);
            local_manager.graph_config.detect_cycles = true;
            local_manager.graph_config.detect_scatter_gather = false;
            local_manager.graph_config.run_mode = RunMode::LOCAL_ARROW;
            local_manager.graph_config.skip_remote_init = true;
            
            total_patterns[0] = 0;
            total_patterns[1] = 0;
            total_patterns[2] = 0;
            t_delta[0] = 0;
            t_delta[1] = 0;
            t_delta[2] = 0;
            int offset_s = 0;
            int offset_e = 0;
            cout << "\n*** Starting Benchmark with TW=" << window << "[h] & thread=" << thread << endl;
            for (int i = 0; i < num_batches; i++){
                // cout << "\t" << i << "/" << num_batches << endl;
                vector<u_int64_t> path;      
                // vector<unordered_set<u_int64_t>> h(unique_ids.size(), unordered_set<u_int64_t>());
                vector<vector<u_int64_t>> cycles;
                
                offset_s = (i + offset) * batch_size;
                offset_e = offset_s + batch_size;
                
                t_start = Clock::now();

                local_manager.ProcessBatch(rows, batch_size, offset_s, thread, nullptr, ce_bins.data());
                // ARROW_RETURN_NOT_OK(local_manager.AddTransactionBatch(rows, batch_size, (i+offset)*batch_size));
                // t_start = Clock::now();
                // #pragma omp parallel for shared(ce_bins, rows) firstprivate(path, h)
                /*
                #pragma omp parallel
                #pragma omp single
                {
                    #pragma omp taskloop shared(ce_bins, rows) firstprivate(path) \
                        grainsize(16)
                    for(int j = (i+offset)*batch_size; j < (i+offset+1)*batch_size; j++){
                        // cout << "#" << j << "\tTrans: " << rows[j].from << "->" << rows[j].to << endl;
                        // local_manager.DetectCycle(rows[j], window*3600, path, 10, &ce_bins[0]);
                        local_manager.DetectCycleOffline(rows[j], window*3600, path, 10, &ce_bins[0]);
                        path.clear();
                        
                        // edge e = edge{unique_ids[rows[j].from], unique_ids[rows[j].to], (long)rows[j].timestamp};
                        // path.push_back(e.from);
                        // path.push_back(e.to);
                        // int temp = FindCycle(graph, 10, path, cycles, 0, e.time, window * 3600
                        // , ce_bins1.data()
                        // );
                        // path.clear();
                        // for (int j = 0; j < 11; j++){
                        //     total_patterns[0] += ce_bins[j];
                        //     ce_bins[j] = 0;
                        //     // total_patterns[1] += ce_bins1[j];
                        //     // ce_bins1[j] = 0;
                        // }
                        // assert(total_patterns[0] == total_patterns[1]);
                        // total_patterns[0] = 0;
                        // total_patterns[1] = 0;
                    }
                    // #pragma omp taskwait  
                } 
                */
                t_end = Clock::now();
                for (int j = 0; j < 11; j++){
                    total_patterns[0] += ce_bins[j];
                    ce_bins[j] = 0;
                }
                t_delta[0] += std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
                // cout << "[new] Found cycles:\t\t" << total_patterns[0] << "\t" << t_delta[0] << endl; 
                // cout << "Batch #" << i << ":\t #Trans/s: " << batch_size/t_delta[0] << endl;
                // cout << "Cache size build up: " << local_manager.cache_count.size() << endl;
                // cout << "Cache repeat hits per bank id:\n";
                // cout << "\tBank id: \t\tNumber hits\n"; 
                // for(auto &temp: local_manager.cache_count){
                //     cout << "\t" << temp.first << "\t\t" << temp.second << endl;
                // }
            }
            cout << " Cache hit / miss\t\t" << local_manager.cache_hit << "/" << local_manager.cache_miss << endl;
            cout << "Hybrid done\n";
            /*
            for (int i = 0; i < num_batches; i++){
                vector<u_int64_t> path;      
                // vector<unordered_set<u_int64_t>> h(unique_ids.size(), unordered_set<u_int64_t>());
                vector<vector<u_int64_t>> cycles;
                vector<int32_t> bins1(11), bins2(11);
                // ARROW_RETURN_NOT_OK(local_manager.AddTransactionBatch(rows, batch_size, (i+offset)*batch_size));
                // local_manager.SetSearchWindow(window * 3600);
                //
                t_start = Clock::now();
                #pragma omp parallel for shared(cycles, ce_bins) firstprivate(path)
                for(int j = (i+offset)*batch_size; j < (i+offset+1)*batch_size; j++){
                    edge e = edge{unique_ids[rows[j].from], unique_ids[rows[j].to], (long)rows[j].timestamp};
                    path.push_back(e.from);
                    path.push_back(e.to);
                    int temp = FindCycle(graph, 10, path, cycles, 0, e.time, window * 3600
                    , ce_bins.data()
                    );
                    path.clear();

                    // local_manager.DetectCycle(rows[j], window*3600, path, 10, bins2.data());

                    // path.clear();
                    // for (int j = 0; j < 11; j++){
                    // total_patterns[1] += ce_bins[j];
                    // ce_bins[j] = 0;
                    // total_patterns[0] += bins2[j];
                    // total_patterns[1] += bins1[j];
                    // bins1[j] = 0;
                    // bins2[j] = 0;
                    // }
                    // assert(total_patterns[0] == total_patterns[1]);
                }
                t_end = Clock::now();
                t_delta[1] += std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
                
                for (int j = 0; j < 11; j++){
                    total_patterns[1] += ce_bins[j];
                    ce_bins[j] = 0;
                }

                // cout << "[old] Found cycles:\t\t" << total_patterns[1] << "\t"<< t_delta << endl; 
                // cout << "Batch #" << i << ":\t #Trans/s: " << batch_size/t_delta << endl;
                //
            }
            cout << "Static Native done\n";
            */

            for (int i = 0; i < num_batches; i++){
                vector<u_int64_t> path;      
                // vector<unordered_set<u_int64_t>> h(unique_ids.size(), unordered_set<u_int64_t>());
                vector<vector<u_int64_t>> cycles;
                // /*
                t_start = Clock::now();
                #pragma omp parallel for shared(cycles, ce_bins) firstprivate(path)
                for(int j = (i+offset)*batch_size; j < (i+offset+1)*batch_size; j++){
                    edge e = edge{unique_ids[rows[j].from], unique_ids[rows[j].to], (long)rows[j].timestamp};
                    path.push_back(e.from);
                    path.push_back(e.to);
                    int temp_v1 = FindCycle_V2(table.get(), 10, path, cycles, 0, e.time, window * 3600
                        , &ce_bins[0]
                        );
                    path.clear();
                }
                t_end = Clock::now();
                t_delta[2] += std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
                for (int j = 0; j < 11; j++){
                    total_patterns[2] += ce_bins[j];
                    ce_bins[j] = 0;
                }
                // cout << "[old arrow] Found cycles:\t" << total_patterns[2] << "\t" << t_delta << endl; 
                // cout << "Batch #" << i << ":\t #Trans/s: " << batch_size/t_delta << endl;
                // */
                
            }
            cout << "Static Arrow done\n";
            cout << "\n*** Results of Benchmark with TW=" << window << "[h] & thread=" << thread << endl;
            std::cout << "[new] Found CE Patterns :\t" << total_patterns[0] << endl; 
            cout << "[old] Found CE Patterns :\t" << total_patterns[1] << endl; 
            std::cout << "[old arrow] Found CE Patterns :\t" << total_patterns[2] << endl; 
            std::cout << "*** Through put in transmissions/second: \n C++ \t Arrow \t\t Hybrid\n ";
            std::cout << (batch_size*num_batches)/t_delta[1] << " \t " 
                << (batch_size*num_batches)/t_delta[2] << " \t " << (batch_size*num_batches)/t_delta[0] << endl;
            // assert(total_patterns[0] == total_patterns[1]);
            // assert(total_patterns[0] == total_patterns[2]);
        }
    }
    return arrow::Status::OK();
}


arrow::Status TestGraphManagerGrpc()
{
    std::cout << "Testing the functionality of GraphManager's gRPC locally \n\n";

    auto arrowBuildInfo = arrow::GetBuildInfo();

    std::cout << "Arrow version=" << arrowBuildInfo.version_string << std::endl;
    arrow::Orchestrator orc;
    std::cout << "Number of OMP Threads: " << omp_get_num_threads() << endl;

    // fp03
    ARROW_RETURN_NOT_OK(orc.AddDeviceLocal(
    0, true, "0.0.0.0:6000",
    (void*)0x700000000000, 32UL*1024*1024*1024
    ));   
    cout << "here\n";

    ARROW_RETURN_NOT_OK(orc.MapDevice(0));
     // fp04
    ARROW_RETURN_NOT_OK(orc.AddDeviceFile(
    1, false, "127.0.0.1:6001",
    (void*)0x710000000000, 16UL*1024*1024*1024, std::string("./mapping1")
    ));
    ARROW_RETURN_NOT_OK(orc.MapDevice(1));
    cout << "there\n";
    ARROW_RETURN_NOT_OK(orc.InitializeServer());
    orc.WaitAllDevicesOnline();

    orc.PrintConfig();

    ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::tf_device> dev, orc.GetDevice(0));
    std::shared_ptr<arrow::MemoryPool> local_memory_pool = dev->memory_pool;
    // Remote memory pool is not used in this scenario
    ARROW_ASSIGN_OR_RAISE(shared_ptr<arrow::tf_device> dev_remote, orc.GetDevice(1));
    std::shared_ptr<arrow::MemoryPool> remote_memory_pool = dev_remote->memory_pool;

    TimePoint t_start, t_end;
    double t_test;
    // Data is read locally
    vector<string> columns;
    vector<row> rows;
    unordered_map<u_int64_t, u_int64_t> unique_ids;
    std::cout << "Started reading data!\n";

    // string file_name = "../datasets/LI-Small-ordered.csv";
    string file_name = "../datasets/HI-Small-Full-ordered.csv";
    // string file_name = "../datasets/HI-Medium-Full-ordered.csv";
    // string file_name = "../datasets/HI-Large-Full-ordered.csv";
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
    
    ARROW_RETURN_NOT_OK(waitFor(STATE_LOCAL_INIT_DONE));

    // Waits for the remote to load data as well and prepare gRPC server
    ARROW_RETURN_NOT_OK(waitFor(STATE_REMOTE_INIT_DONE));
    
    double performance[NUMBER_BATCHES][8] = {};

    int batch_size = BATCH_SIZE;
    int num_batches = NUMBER_BATCHES;
    int window_size = 3600 * 24;
    int total_patterns[3] = {0, 0, 0};
    int offset = 0;
    int offset_end = 0;
    vector<int32_t> sc_bins(31);
    vector<int32_t> ce_bins(11);
    vector<int> threads = {4};
    vector<int> sg_windows = {6};
    vector<int> ce_windows = {24};
    vector<SCPattern> patterns;
    double throughput[15][5];
    GraphManager graph_manager = GraphManager(unique_ids, local_memory_pool, nullptr);
    // graph_manager.client = std::make_shared<CacheGrpcClient>(
    // grpc::CreateChannel("127.0.0.1:6002", grpc::InsecureChannelCredentials()));
    // cout << "Created an async stub in the new GraphManager\n";
    graph_manager.UseRemote(false);
    
    int temp1=0, temp2=0;
    int i = 0;
    while(true)
    {
        temp2 = std::min(batch_size, (int)rows.size()-temp1);
        graph_manager.AddTransactionBatch(rows, temp2, temp1);
        if(i++ % 1000 == 0)
            cout << "Added batch #" << i << " to the GraphManager in " << " s\n";
        temp1 += batch_size;
        if (temp1 >= rows.size()){
            cout << "#transactions added: " << temp1 << " - last batch size: " << temp2 << endl;
            break;
        }    
    }

    int grpc_calls_counter=0;
    int grpc_calls_counter2=0;
    int cache_sizes[4] = {4*4096, 2*4096, 1*4096, 0};
    // int r=0, c=0;
    // for(auto window: sg_windows){
    for(auto window: sg_windows){
        for(auto thread: threads){
            // c = 0;
            omp_set_num_threads(thread);
            cout << "\n*** Starting Benchmark with TW=" << window << "[h] & thread=" << thread << endl;
                
            total_patterns[0] = 0;
            total_patterns[1] = 0;
            total_patterns[2] = 0;
            

            GraphManager local_manager(graph_manager);
            local_manager.SetSearchWindow(window*3600);
            // local_manager.graph_config.run_mode = RunMode::GRPC_SYNC;
            local_manager.graph_config.run_mode = RunMode::GRPC_ASYNC;

            local_manager.SetCacheEjectionPolicy(EjectionMode::LFU_LRU);
            // local_manager.SetCacheEjectionPolicy(EjectionMode::LRU);
            local_manager.graph_config.detect_cycles = false;
            local_manager.graph_config.detect_scatter_gather = true;

            local_manager.client = std::make_shared<CacheGrpcClient>(
            grpc::CreateChannel("127.0.0.1:6002", grpc::InsecureChannelCredentials()));
            cout << "Created an async stub in the new GraphManager\n";
            // local_manager.CreateGrpcChannels(1);
            // cout << "Created 1 stubs in the new GraphManager as well\n";

            // local_manager.cache_hit = 0;
            // local_manager.cache_miss = 0;
            grpc_calls_counter=0;
            
            // GraphManager local_manager2(graph_manager);
            // local_manager2.graph_config.run_mode = RunMode::LOCAL_ARROW;
            // // local_manager2.graph_config.run_mode = RunMode::GRPC_SYNC;
            // // local_manager2.graph_config.run_mode = RunMode::GRPC_ASYNC;
            // local_manager2.cache_hit = 0;
            // local_manager2.cache_miss = 0;
            // local_manager2.SetSearchWindow(window*3600);
            // local_manager2.SetCacheEjectionPolicy(EjectionMode::LFU_LRU);
            // local_manager2.graph_config.detect_cycles = false;
            // local_manager2.graph_config.detect_scatter_gather = true;
            // local_manager2.graph_config.real_time = false;
            
            // local_manager2.CreateGrpcChannels(1);
            // cout << "Created 1 stubs in the new GraphManager as well\n";
            double t_delta[3] = {0, 0, 0};
            double temp;
            double temp2 = 0;
            
            int cache_hit_counter = 0;
            int cache_miss_counter = 0;
            for(int j = 0; j < 1; j++){
                cache_hit_counter = 0;
                cache_miss_counter = 0;
                if(j == 3){
                    local_manager.graph_config.use_cache = false;
                } else {
                    local_manager.SetCacheSize(cache_sizes[j]);
                    local_manager.cache_hit = 0;
                    local_manager.cache_miss = 0;
                }
                t_delta[0] = 0;
            for(int i = 0; i < num_batches; i++){
                if (i % 1000 == 0) 
                    cout << "\t*** Hybrid gRPC #Batch " << i << "/" << num_batches 
                        << " w/ cache: "<< cache_sizes[j] << endl;
                // total_patterns[0] = 0;
                offset = (i+S_DATA_OFFSET)*batch_size;
                offset_end = offset + batch_size;
                // offset_end = offset + 100;
                // std::cout << "\n#" << i << ": " << "transactions " << offset << " till " << offset_end << endl;
                // With GraphManager, i.e., hybrid   
                // local_manager.AddTransactionBatch(rows, batch_size, offset);                
                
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
                temp2 += temp;
                double a_shit = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
                // cout << "Batch #" << i << ": " << a_shit << " [s]\n"; 
                // performance[i][2] = BATCH_SIZE/a_shit;
                // std::cout << "[new] Found SC Patterns :\t" << total_patterns[0] << "\t" << temp << endl; 
                // if (i % 1 == 0)
                // {
                    cache_hit_counter += local_manager.cache_hit;
                    cache_miss_counter += local_manager.cache_miss;
                    // std::cout << "Batch #" << i << ":\t #Trans/s: " << (10*batch_size)/temp2 << endl;
                    temp2 = 0;
                    // cout << i << "\t Cache hit / (hit+miss)\t\t" << local_manager.cache_hit << "/" << 
                    // local_manager.cache_miss+local_manager.cache_hit << endl;
                    // cout << "\tHit percentage: " << (double)local_manager.cache_hit/(double)(local_manager.cache_hit+local_manager.cache_miss) << endl;
                    performance[i][2*j] = (double)local_manager.cache_hit / (double)(local_manager.cache_hit+local_manager.cache_miss);
                    performance[i][2*j+1] = (double)batch_size/temp;
                    local_manager.cache_hit = 0;
                    local_manager.cache_miss = 0;
                // }
                // double a_shit = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
                // cout << "Batch #" << i << ": " << a_shit << " [s]\n"; 
                // if(i % 1000 == 0)
                //     FloatArrayToCsv(&performance[0][0], NUMBER_BATCHES, 8, "HI-Medium-cache-througput.csv");
            }
            // FloatArrayToCsv(&performance[0][0], NUMBER_BATCHES, 8, "HI-Small-SG-cache-througput.csv");
            // FloatArrayToCsv(&performance[0][0], NUMBER_BATCHES, 8, "HI-Medium-cache-througput.csv");

            std::cout << local_manager.client->calls_count << " -> average response time: " << local_manager.client->response_time / local_manager.client->calls_count << endl;
            std::cout << "*** Hybrid gRPC through put in transmissions/second:\t ";
            std::cout << (batch_size*num_batches)/t_delta[0] << endl;
            local_manager.client->calls_count = 0;
            local_manager.client->response_time = 0;
            }

            // std::cout << 128/t_delta[0] << endl;
            // cout << "\t Cache hit / (hit+miss)\t\t" << local_manager.cache_hit << "/" << 
            // cache_miss_counter + cache_hit_counter << endl;
            // cout << "\tHit percentage: " << (double)cache_hit_counter/(double)(cache_hit_counter+cache_miss_counter) << endl;
            // grpc_calls_counter += cache_miss_counter;
            // cout << grpc_calls_counter<< " -> Number of gRPC/s:\t" << double(grpc_calls_counter)/t_delta[0] << endl;
            // grpc_calls_counter2 += grpc_calls_counter;


            // for(int i = 0; i < num_batches; i++){
            //     if (i % 1000 == 0) cout << "\t*** Hybrid local #Batch " << i << "/" << num_batches << endl;
            //     // total_patterns[0] = 0;
            //     offset = (i+S_DATA_OFFSET)*batch_size;
            //     offset_end = offset + batch_size;
            //     // offset_end = offset + 100;
            //     // std::cout << "\n#" << i << ": " << "transactions " << offset << " till " << offset_end << endl;
            //     // local_manager2.AddTransactionBatch(rows, batch_size, offset);
            //     // With GraphManager, i.e., hybrid                   
            //     t_start = Clock::now();
            //     local_manager2.ProcessBatch(rows, batch_size, offset, thread, &sc_bins[0], ce_bins.data());
            //     // local_manager2.ProcessBatch(rows, rows.size(), 0, thread, &sc_bins[0], ce_bins.data());

            //     // #pragma omp parallel for shared(sc_bins)
            //     // for(int j = offset; j < offset_end; j++){
            //     //     local_manager.DetectScatterGather(rows[j], window*3600, &sc_bins[0]);
            //     // }        
            //     t_end = Clock::now();
            //     for (int j = 0; j < 31; j++){
            //         total_patterns[1] += sc_bins[j];
            //         sc_bins[j] = 0;
            //     }
            //     // for (int j = 0; j < 11; j++){
            //     //     total_patterns[1] += ce_bins[j];
            //     //     ce_bins[j] = 0;
            //     // }
            //     temp = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
            //     t_delta[1] += temp;

            //     // cout << "Batch #" << i << ": " << a_shit << " [s]\n"; 
            //     performance[i][0] = BATCH_SIZE/temp;
            //     // cout << i << "\t Cache hit / (hit+miss)\t\t" << local_manager2.cache_hit << "/" << 
            //     // local_manager2.cache_miss+local_manager2.cache_hit << endl;
            //     // cout << "\tHit percentage: " << (double)local_manager2.cache_hit/(double)(local_manager2.cache_hit+local_manager2.cache_miss) << endl;
            // }
            // // FloatArrayToCsv(&performance[0][0], NUMBER_BATCHES, 8, "HI-Medium-CE-througput.csv");
            // FloatArrayToCsv(&performance[0][0], NUMBER_BATCHES, 8, "HI-Medium-SG-througput.csv");
            // std::cout << "*** Hybrid local through put in transmissions/second:\t ";
            // std::cout << (batch_size*num_batches)/t_delta[1] << endl;


            // for(int i = 0; i < num_batches; i++){
            //     if (i % 1000 == 0) cout << "\t*** Static C++ #Batch " << i << "/" << num_batches << endl;
            //     // total_patterns[0] = 0;
            //     offset = (i+S_DATA_OFFSET)*batch_size;
            //     // offset_end = offset + batch_size;
            //     offset_end = offset + 128;
            //     // std::cout << "\n#" << i << ": " << "transactions " << offset << " till " << offset_end << endl;
                
            //     // /*  With C++ Native
            //     t_start = Clock::now();
            //     #pragma omp parallel for shared(patterns, sc_bins)
            //     for(int j = offset; j < offset_end; j++){
            //         edge e = edge{unique_ids[rows[j].from], unique_ids[rows[j].to], (long)rows[j].timestamp};
            //         DetectScatterGather_V2(e, graph, r_graph, patterns, window*3600 , &sc_bins[0]);    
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
            // // std::cout << (batch_size*num_batches)/t_delta[1] << endl;
            // std::cout << 128/t_delta[1] << endl;

            // for(int i = 0; i < num_batches; i++){
            //     if (i % 1000 == 0) cout << "\t*** Static Arrow #Batch " << i << "/" << num_batches << endl;
            //     offset = (i+S_DATA_OFFSET)*batch_size;
            //     offset_end = offset + batch_size;
            //     // offset_end = offset + 128;
            //     // /* With Arrow
            //     t_start = Clock::now();
            //     // cout << "Starting local arrow\n";
            //     #pragma omp parallel for shared(patterns, sc_bins)
            //     for(int j = offset; j < offset_end; j++){
            //         edge e = edge{unique_ids[rows[j].from], unique_ids[rows[j].to], (long)rows[j].timestamp};
            //         DetectScatterGather_V2(table, r_table, e, patterns, window*3600, &sc_bins[0], false);
            //     }
            //     #pragma omp taskwait
                
            //     t_end = Clock::now();
            //     temp = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
            //     t_delta[2] += temp;
            //     // total_patterns[2] = 0;
            //     for (int j = 0; j < 31; j++){
            //         total_patterns[2] += sc_bins[j];
            //         sc_bins[j] = 0;
            //     }
            //     // std::cout << "[old arrow] Found SC Patterns :\t" << total_patterns[2] << "\t" << temp << endl; 
            //     // std::cout << "Batch #" << i << ":\t #Trans/s: " << batch_size/temp << endl;
            //     // */
            //     // vector<u_int64_t> path;      
            //     // // vector<unordered_set<u_int64_t>> h(unique_ids.size(), unordered_set<u_int64_t>());
            //     // vector<vector<u_int64_t>> cycles;
            //     // // /*
            //     // t_start = Clock::now();
            //     // // #pragma omp parallel
            //     // // {
            //     // //     #pragma single
            //     // //     {
            //     // //         #pragma omp taskloop shared(cycles, ce_bins) firstprivate(path) \
            //     // //         num_tasks(128)
            //     // //         for(int j = 0; j < rows.size(); j++){
            //     // //             edge e = edge{unique_ids[rows[j].from], unique_ids[rows[j].to], (long)rows[j].timestamp};
            //     // //             path.push_back(e.from);
            //     // //             path.push_back(e.to);
            //     // //             int temp_v1 = FindCycle_V2(table.get(), 10, path, cycles, 0, e.time, window * 3600
            //     // //                 , &ce_bins[0]
            //     // //                 );
            //     // //             path.clear();
            //     // //         }
            //     // //         #pragma omp taskwait
            //     // //     }
            //     // // }
            //     // #pragma omp parallel for shared(cycles, ce_bins) firstprivate(path)
            //     // for(int j = offset; j < offset_end; j++){
            //     //     edge e = edge{unique_ids[rows[j].from], unique_ids[rows[j].to], (long)rows[j].timestamp};
            //     //     path.push_back(e.from);
            //     //     path.push_back(e.to);
            //     //     int temp_v1 = FindCycle_V2(table.get(), 10, path, cycles, 0, e.time, window * 3600
            //     //         , &ce_bins[0]
            //     //         );
            //     //     path.clear();
            //     // }
            //     // t_end = Clock::now();
            //     // t_delta[2] += std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
            //     // for (int j = 0; j < 11; j++){
            //     //     total_patterns[2] += ce_bins[j];
            //     //     ce_bins[j] = 0;
            //     // }
            //     // cout << "[old arrow] Found cycles:\t" << total_patterns[2] << "\t" << t_delta << endl; 
            //     // cout << "Batch #" << i << ":\t #Trans/s: " << batch_size/t_delta << endl;
            //     // */
            //     double a_shit = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
            //     // cout << "Batch #" << i << ": " << a_shit << " [s]\n"; 
            //     performance[i][1] = BATCH_SIZE/a_shit;
            // }
            // std::cout << "*** Static Arrow through put in transmissions/second:\t ";
            // std::cout << (batch_size*num_batches)/t_delta[2] << endl;
            // std::cout << 128/t_delta[2] << endl;

            // assert(total_patterns[0] == total_patterns[2]);
            // assert(total_patterns[2] == total_patterns[1]);
            std::cout << "\n*** Results of Benchmark with TW=" << window << "[h] & thread=" << thread << endl;  
            // << ", remote= "<< using_remote << endl;
            // std::cout << "*** Through put in transmissions/second: \n C++ \t Arrow \t\t Hybrid\n ";
            std::cout << "*** Through put in transmissions/second: \n Arrow \t\t Hybrid \t\t Hybrid gRPC\n ";
            std::cout << (batch_size*num_batches)/t_delta[2] << " \t\t" 
                << (batch_size*num_batches)/t_delta[1] << " \t\t" << (batch_size*num_batches)/t_delta[0] << endl;
            // std::cout << (batch_size*num_batches)/t_delta[1] << " \t " 
            //     << 128/t_delta[2] << " \t " << 128/t_delta[0] << endl;
            std::cout << total_patterns[2] << ")\t\t(" << total_patterns[1] << ")\t\t(" << total_patterns[0] << endl;
            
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
    // FloatArrayToCsv(&performance[0][0], NUMBER_BATCHES, 3, "HI-Small-throughput_per_batch.csv");
    // FloatArrayToCsv(&performance[0][0], NUMBER_BATCHES, 8, "HI-Small-cache-througput.csv");

    // orc.PrintConfig();
    ARROW_RETURN_NOT_OK(waitFor(STATE_POST_INIT));

    ARROW_RETURN_NOT_OK(waitFor(STATE_FILL1_DONE));

    ARROW_RETURN_NOT_OK(waitFor(STATE_FILL1_DONEWAIT));

    ARROW_RETURN_NOT_OK(waitFor(STATE_FILL3_DONE));

    ARROW_RETURN_NOT_OK(waitFor(STATE_PRE_PROG_END));
    ARROW_RETURN_NOT_OK(waitFor(STATE_PROG_DONE));
    ARROW_RETURN_NOT_OK(orc.ShutdownServer());
    std::cout << GraphManager::r_cache_hit << " grpc calls same as miss rate? " << grpc_calls_counter2 << endl;
    return arrow::Status::OK();
}

arrow::Status TestGraphManagerGrpcServer() {
	perf("");
	arrow::Orchestrator orc;
	// Not able to write to remote memory
	ARROW_RETURN_NOT_OK(orc.AddDeviceFile(
		0, false, "127.0.0.1:6000", 
		(void*)0x700000000000, 32UL*1024*1024*1024, std::string("./mapping0")));
	ARROW_RETURN_NOT_OK(orc.MapDevice(0));

	ARROW_RETURN_NOT_OK(orc.AddDeviceLocal(
		1, true, "0.0.0.0:6001", 
		(void*)0x710000000000, 32UL*1024*1024*1024));
	ARROW_RETURN_NOT_OK(orc.MapDevice(1));

	ARROW_RETURN_NOT_OK(orc.InitializeServer());
	orc.WaitAllDevicesOnline();
	perf("WaitAllDevicesOnline");
	orc.PrintConfig();

    ARROW_ASSIGN_OR_RAISE(shared_ptr<arrow::tf_device> dev_remote, orc.GetDevice(1));
    std::shared_ptr<arrow::MemoryPool> local_memory_pool = dev_remote->memory_pool;
	
	
	TimePoint t_start, t_end;
    double t_test;
    // Data is read locally
    vector<string> columns;
    vector<row> rows;
    unordered_map<u_int64_t, u_int64_t> unique_ids;
    std::cout << "Started reading data!\n";

    // string file_name = "../datasets/LI-Small-ordered.csv";
    string file_name = "../datasets/HI-Small-Full-ordered.csv";
    // string file_name = "../datasets/HI-Medium-Full-ordered.csv";
    // string file_name = "../datasets/HI-Large-Full-ordered.csv";
    // string file_name = "../LI-Large-ordered.csv";
    readCSV(file_name, true, columns, rows);
    std::cout << "Finished reading data! " << file_name << "\n";
    u_int64_t num_accounts = CreateUniqueId(rows, unique_ids, false);

	
	ARROW_RETURN_NOT_OK(waitFor(STATE_LOCAL_INIT_DONE));

	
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

	GraphManager manager = GraphManager(unique_ids, local_memory_pool);
    cout << "after graph manager\n";
	int batch_size = BATCH_SIZE;
	// Create a graph manager here and load all data into it
	int temp1=0, temp2=0;
    int i = 0;
    while(true)
    {
        temp2 = std::min(batch_size, (int)rows.size()-temp1);
        manager.AddTransactionBatch(rows, temp2, temp1);
        if(i++ % 1000 == 0)
            cout << "Added batch #" << i << " to the GraphManager in " << " s\n";
        temp1 += batch_size;
        if (temp1 >= rows.size()){
            cout << "#transactions added: " << temp1 << " - last batch size: " << temp2 << endl;
            break;
        }    
    }
	// Extract the tables' information
	manager.CreateSharedArrowData(false);
	manager.CreateSharedArrowData(true);
	manager.InitializeCacheServer("0.0.0.0:6002", true);
	manager.InitializeCacheServer("0.0.0.0:6002", false);
	// Ready the new gRPC service (use same listening port?)
	
	ARROW_RETURN_NOT_OK(waitFor(STATE_REMOTE_INIT_DONE));

	
	ARROW_RETURN_NOT_OK(waitFor(STATE_POST_INIT));

	
	// std::cout << "Done re-creating tables on remote\n\n";
	ARROW_RETURN_NOT_OK(waitFor(STATE_FILL1_DONE));
	
 	ARROW_RETURN_NOT_OK(waitFor(STATE_FILL1_DONEWAIT));

	ARROW_RETURN_NOT_OK(waitFor(STATE_FILL3_DONE));

	ARROW_RETURN_NOT_OK(waitFor(STATE_PRE_PROG_END));
    ARROW_RETURN_NOT_OK(waitFor(STATE_PROG_DONE));

    cout << GraphManager::grpc_calls << endl;
    ARROW_RETURN_NOT_OK(orc.ShutdownServer());
	ARROW_RETURN_NOT_OK(manager.ShutdownServer());

    return arrow::Status::OK();
}

