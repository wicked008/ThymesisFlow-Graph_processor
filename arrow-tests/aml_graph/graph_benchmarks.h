#pragma once
#include <omp.h>
#include <chrono>

// #define NORMAL_BATCH
#define NORMAL_INF
// #define ARROW_BATCH
#define ARROW_INF

#define BM_SG
#define BM_CE

#define MAX_DEPTH 10

using Clock = std::chrono::high_resolution_clock;
using TimePoint = std::chrono::time_point<Clock>;

// void FloatArrayToCsv(double * array, unsigned int rows, unsigned int columns, const char * fn) {
//   std::ofstream of;
//   of.open(fn);
//   for (unsigned int r = 0; r < rows; r++) {
//     for (unsigned int c = 0; c < columns; c++) {
//       of << *(array + r*columns + c);
//       if (c != (columns-1)) 
//         of << ",";
//     }
//     of << "\n";
//   }
//   of.close();
// }

arrow::Status RunBenchmarks() {

  auto arrowBuildInfo = arrow::GetBuildInfo();
  
  std::cout << "Arrow version=" << arrowBuildInfo.version_string << std::endl;
 	arrow::Orchestrator orc;
  std::cout << "Number of OMP Threads: " << omp_get_num_threads() << endl;
	// ARROW_RETURN_NOT_OK(orc.AddDeviceFile(
	// 	0, true, "127.0.0.1:6000", 
	// 	(void*)0x710000000000, 100*64*16384, std::string("./mapping0")));

  ARROW_RETURN_NOT_OK(orc.AddDeviceLocal(
    0, true, "127.0.0.1:6000",
    (void*)0x710000000000, 16UL*1024*1024*1024));

  // ARROW_RETURN_NOT_OK(orc.AddDeviceFile(
  //   1, false, "172.20.26.88:6001",
  //   (void*)0xB00000000000, 4UL*1024*1024, std::string("/dev/mishmem-s1")
  // ));

  ARROW_RETURN_NOT_OK(orc.InitializeServer());
  ARROW_RETURN_NOT_OK(orc.MapDevice(0));
  // ARROW_RETURN_NOT_OK(orc.MapDevice(1));

	ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::tf_device> dev, orc.GetDevice(0));
	std::shared_ptr<arrow::MemoryPool> local_memory_pool = dev->memory_pool;
  // ARROW_ASSIGN_OR_RAISE(shared_ptr<arrow::tf_device> dev_remote, orc.GetDevice(1));
  // std::shared_ptr<arrow::MemoryPool> remote_memory_pool = dev_remote->memory_pool;


  vector<string> columns;
  vector<row> rows_1, rows;
  unordered_map<u_int64_t, u_int64_t> uniqueId;

  // string file_name = "../LI-Small.csv";
  string file_name = "../LI-Small-ordered.csv";
  // string file_name = "/run/media/keyvan/Crucial_X8/LI-Large.csv";
  // string file_name = "/run/media/keyvan/Crucial_X8/LI-Large-ordered.csv";
  // string out_file = "/run/media/keyvan/Crucial_X8/LI-Large-ordered-2x.csv";
  // string out_file = "/run/media/keyvan/Crucial_X8/LI-Large-ordered(1).csv";

  // string file_name = "/tmp/LI-Large.csv";
  readCSV(file_name, true, columns, rows);
  u_int64_t num_accounts = CreateUniqueId(rows, uniqueId, false);
  // DuplicateRows(rows, uniqueId, rows_1, 1);
  // cout << "New rows size: " << rows_1.size() << endl;
  // RowsToCsv(rows_1, columns, out_file);
  // return arrow::Status::OK();

  vector<unordered_map<u_int64_t, vector<long> >> graph(num_accounts);
  CreateInMemoryGraph(rows, uniqueId, graph);

  vector<unordered_map<u_int64_t, vector<long> >> r_graph(num_accounts);
  CreateReverseInMemoryGraph(rows, uniqueId, r_graph);

  TimePoint t_start, t_end, t_start_g, t_end_g;
  double t_delta;

  std::shared_ptr<arrow::Table> table, r_table;
  std::shared_ptr<arrow::Table> table_v1, r_table_v1;
  ARROW_ASSIGN_OR_RAISE(table_v1, CreateArrowInMemoryGraphV1(graph, local_memory_pool.get(), false, true));
  ARROW_ASSIGN_OR_RAISE(table, CreateArrowInMemoryGraphV2(graph, local_memory_pool.get(), false, true));
  std::cout << "Finished intialiazing both versions of graph!\n\n";

  ARROW_ASSIGN_OR_RAISE(r_table_v1, CreateArrowInMemoryGraphV1(r_graph, local_memory_pool.get(), true, true));
  ARROW_ASSIGN_OR_RAISE(r_table, CreateArrowInMemoryGraphV2(r_graph, local_memory_pool.get(), true, true));
  std::cout << "Finished intialiazing both versions of REVERSE graph!\n\n";

  int threads_counts[7] = {1, 4, 12, 20, 20, 24, 48};
  int sg_time_windows[4] = {6, 24, 72, 240};
  int ce_time_windows[3] = {24, 72, 240};
  int len_threads = 1;
  int len_tw_sg = 4;
  int len_tw_ce = 3;

  // int offset = 0;
  int offset = 2048 * 1980;
  // int offset = 2048 * 50000; // * 2;

  double sum_times[28][6] = {0};
  double sum_times_2[21][6] = {0};
  int tmp1 = 0, tmp2 = 0;
  // t_start = Clock::now();
  int batch_size = 2048 ; // * 2;
  int num_batches = 10;
  // int batch_size_inf = rows.size();
  int batch_size_inf = batch_size*num_batches;
  vector<SCPattern> patterns, patterns_2, patterns_3, patterns_4, patterns_4_v1;
  int32_t scatter_gather_bins[48][31] = {0};

  vector<vector<int32_t>> sc_bins, sc_bins_v1;
  for (int i = 0; i < 48; i++){
    vector<int32_t> temp(31, 0);    
    sc_bins.push_back(temp);

    vector<int32_t> temp_v1(31,0);
    sc_bins_v1.push_back(temp_v1);
  }

  vector<vector<int32_t>> ce_bins, ce_bins_v1;
  for (int i = 0; i < 48; i++){
    vector<int32_t> temp(11, 0);
    ce_bins.push_back(temp);

    vector<int32_t> temp_v1(11, 0);
    ce_bins_v1.push_back(temp_v1);
  }

  cout << "Total transactions processed: " << batch_size_inf << " = " << num_batches << " x " << batch_size << endl;
  cout << "\t Index range: " << offset << " -> " << offset + batch_size_inf << endl;
  // omp_set_max_active_levels(2);
  // omp_set_nested(true);
  // omp_set_dynamic(0);
  
#ifdef BM_SG
  /*
    BENCHMARKS FOR SCATTER-GATHER DETECTION
  */
 #ifdef NORMAL_BATCH
   for(auto l = 0; l < len_tw_sg; l++){ //tw
    for(auto k = 0; k < len_threads; k++){    //threads
      omp_set_num_threads(threads_counts[k]);
      t_start_g = Clock::now();
      for(int j = 0; j < num_batches; j++){
        #pragma omp parallel for private(t_start, t_end, t_delta) shared(sum_times, patterns)
        for(int i = 0; i < batch_size; i++){
          int r = i + j*batch_size + offset;
          edge e = edge{uniqueId[rows[r].from], 
            uniqueId[rows[r].to], 
            (long)rows[r].timestamp};

          // t_start = Clock::now();
          DetectScatterGather_V2(e, graph, r_graph, patterns, sg_time_windows[l] * 3600);    
          // t_end = Clock::now();
          // t_delta = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;

          // #pragma omp critical
          // {
          //   sum_times[0][0] += t_delta;
          // }

          // cout << "Time for naive V2: " << t_delta << " seconds" << endl;

          // cout << "#" << i << "\tNormal V2: "<< patterns_2.size() << endl;
          // cout << e.from << "->" << e.to << endl;
          // tmp2 = patterns_2.size();
          // for (auto t: patterns_2){
          //   cout << t.from << " -> " << t.to << " with I = " << t.I << endl;
          // }
          // patterns.clear();
        } 

      }        
      t_end_g = Clock::now();
      t_delta = std::chrono::duration<double, std::milli>(t_end_g-t_start_g).count() / 1000;
      sum_times[l*len_threads + k][0] = t_delta;
      cout << "(" << patterns.size() << ") #thread = " << threads_counts[k] << ", tw=" << sg_time_windows[l]<< "[h]\t" << t_delta
        << "(s)\t Normal Scatter-Gather (2048)\n\n";
      patterns.clear();
    }
  }
#endif
  cout << "1/6 done\n";
#ifdef NORMAL_INF
  for(auto k = 0; k < len_tw_sg; k++){ //tw
    for(auto j = 0; j < len_threads; j++){    //threads
      omp_set_num_threads(threads_counts[j]);
      t_start_g = Clock::now();
      #pragma omp parallel for private(t_start, t_end, t_delta) shared(sum_times, patterns_2)
      for(int i = 0; i < batch_size_inf; i++){
        auto t = omp_get_thread_num();
        int r = i + offset;
        edge e = edge{uniqueId[rows[r].from], uniqueId[rows[r].to], (long)rows[r].timestamp};

        // t_start = Clock::now();
        DetectScatterGather_V2(e, graph, r_graph, patterns_2, sg_time_windows[k]*3600
          , &sc_bins[t][0]);    
        // t_end = Clock::now();
        // t_delta = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
        
        // Note: this is non-essential, there is no overhead in the loop
        // #pragma omp critical
        // {
        //   sum_times[k*len_threads + j][1] += t_delta;
        // }
      } 
      t_end_g = Clock::now();
      t_delta = std::chrono::duration<double, std::milli>(t_end_g-t_start_g).count() / 1000;
      sum_times[k*len_threads + j][1] = t_delta;
      
      int32_t result_2[31] = {0};
      auto total_patterns = 0;
      for (int j = 0; j < 31; j++){  // bins
        for (int i = 0; i < 20; i++){ // threads
          result_2[j] += sc_bins[i][j];
          sc_bins[i][j] = 0;
        }
        // assert(result_2[j] == result_1[j]);
        cout << "bin: " << j << "= " << result_2[j] << endl;
        total_patterns += result_2[j];
      }
      cout <<  "(" << total_patterns << ") #thread = " << threads_counts[j] << ", tw=" << sg_time_windows[k]<< "[h]\t" << t_delta
        << "(s)\t Normal Scatter-Gather done (inf)\n\n";
      patterns_2.clear();
    }
  }
#endif
  // assert(patterns.size() == patterns_2.size());
  // cout << patterns.size() << endl;
  cout << "2/6 done\n";

#ifdef ARROW_BATCH
  for(auto l = 0; l < len_tw_sg; l++){ //tw
    for(auto k = 0; k < len_threads; k++){    //threads
      omp_set_num_threads(threads_counts[k]);
      t_start_g = Clock::now();
      for(int j = 0; j < num_batches; j++){  
        #pragma omp parallel for private(t_start, t_end, t_delta) shared(sum_times, patterns_3)
        for(int i = 0; i < batch_size; i++){
          int r = i + j*batch_size + offset;
          edge e = edge{uniqueId[rows[r].from], 
            uniqueId[rows[r].to], 
            (long)rows[r].timestamp};

          // t_start = Clock::now();
          DetectScatterGather_V2(table, r_table, e, patterns_3, sg_time_windows[l] * 3600);    
          // t_end = Clock::now();
          // t_delta = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
              
          // if (temp > 0 ){
          //   cout << "#"<< i << " Cycles found for " << e.from << " -> " << e.to;
          //   cout << ": " << temp << endl;
          // }
          // assert(temp == cycles.size());
            
      // Note: this is non-essential, there is no overhead in the loop
          // #pragma omp critical
          // {
          //   sum_times[1][0] += t_delta;
          // }
        } 
      }
      t_end_g = Clock::now();
      t_delta = std::chrono::duration<double, std::milli>(t_end_g-t_start_g).count() / 1000;
      sum_times[l*len_threads + k][2] = t_delta;
      cout << "(" << patterns_3.size() << ") #thread = " << threads_counts[k] << ", tw=" << sg_time_windows[l]<< "[h]\t" << t_delta
        << "(s)\t Local Arrow Scatter-Gather (2048)\n\n";
      patterns_3.clear();
    }
  }
#endif
  cout << "3/6 done\n";
  int32_t result_1[31] = {0};    
  for (int j = 0; j < 31; j++){ // bins
    for (int i = 0; i < 20; i++){ // threads
      result_1[j] += scatter_gather_bins[i][j];
      scatter_gather_bins[i][j] = 0;
    }
  }

#ifdef ARROW_INF
  for(auto k = 0; k < len_tw_sg; k++){  // tw
    for(auto j = 0; j < len_threads; j++){  // threads
      omp_set_num_threads(threads_counts[j]);
      t_start_g = Clock::now();
      #pragma omp parallel for private(t_start, t_end, t_delta) shared(sum_times, patterns_4_v1)
      for(int i = 0; i < batch_size_inf; i++){
        int r = i + offset;
        edge e = edge{uniqueId[rows[r].from], 
          uniqueId[rows[r].to], 
          (long)rows[r].timestamp};
        auto t = omp_get_thread_num();
        // t_start = Clock::now();
          
        DetectScatterGather_V1(table_v1, r_table_v1, e, patterns_4_v1, sg_time_windows[k]*3600
          , &sc_bins_v1[t][0]);
        // t_end = Clock::now();
        // t_delta = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
            
        // if (temp > 0 ){
        //   cout << "#"<< i << " Cycles found for " << e.from << " -> " << e.to;
        //   cout << ": " << temp << endl;
        // }
        // assert(temp == cycles.size());

        // Note: this is non-essential, there is no overhead in the loop
        // #pragma omp critical
        // {
        //   sum_times[k*len_threads + j][3] += t_delta;
        // }
      } 
      t_end_g = Clock::now();
      t_delta = std::chrono::duration<double, std::milli>(t_end_g-t_start_g).count() / 1000;
      sum_times[k*len_threads + j][3] = t_delta;

      int32_t result_2_v1[31] = {0};
      auto total_patterns_v1 = 0;
      for (int j = 0; j < 31; j++){  // bins
        for (int i = 0; i < 20; i++){ // threads
          result_2_v1[j] += sc_bins_v1[i][j];
          sc_bins_v1[i][j] = 0;
        }
        // assert(result_2[j] == result_1[j]);
        cout << "bin: " << j << "= " << result_2_v1[j] << endl;
        total_patterns_v1 += result_2_v1[j];
      }
      cout <<  "(" << total_patterns_v1 << ") #thread = " << threads_counts[j] << ", tw=" << sg_time_windows[k]<< "[h]\t" << t_delta
        << "(s)\t Local Arrow Scatter-Gather V1 done (inf)\n\n";
      patterns_4_v1.clear();
    }
  }
#endif
  cout << "V1 4/6 done\n";
  
#ifdef ARROW_INF
  for(auto k = 0; k < len_tw_sg; k++){  // tw
    for(auto j = 0; j < len_threads; j++){  // threads
      omp_set_num_threads(threads_counts[j]);
      t_start_g = Clock::now();
      #pragma omp parallel for private(t_start, t_end, t_delta) shared(sum_times, patterns_4)
      for(int i = 0; i < batch_size_inf; i++){
        int r = i + offset;
        edge e = edge{uniqueId[rows[r].from], 
          uniqueId[rows[r].to], 
          (long)rows[r].timestamp};
        auto t = omp_get_thread_num();
        // t_start = Clock::now();
        DetectScatterGather_V2(table, r_table, e, patterns_4, sg_time_windows[k]*3600    
          // , &scatter_gather_bins[t][0]);    
          , &sc_bins[t][0]);
          
        // t_end = Clock::now();
        // t_delta = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
            
        // if (temp > 0 ){
        //   cout << "#"<< i << " Cycles found for " << e.from << " -> " << e.to;
        //   cout << ": " << temp << endl;
        // }
        // assert(temp == cycles.size());

        // Note: this is non-essential, there is no overhead in the loop
        // #pragma omp critical
        // {
        //   sum_times[k*len_threads + j][3] += t_delta;
        // }
      } 
      t_end_g = Clock::now();
      t_delta = std::chrono::duration<double, std::milli>(t_end_g-t_start_g).count() / 1000;
      sum_times[k*len_threads + j][3] = t_delta;

      int32_t result_2[31] = {0};
      auto total_patterns = 0;
      for (int j = 0; j < 31; j++){  // bins
        for (int i = 0; i < 20; i++){ // threads
          result_2[j] += sc_bins[i][j];
          sc_bins[i][j] = 0;
        }
        // assert(result_2[j] == result_1[j]);
        cout << "bin: " << j << "= " << result_2[j] << endl;
        total_patterns += result_2[j];

      }
      cout <<  "(" << total_patterns << ") #thread = " << threads_counts[j] << ", tw=" << sg_time_windows[k]<< "[h]\t" << t_delta
        << "(s)\t Local Arrow Scatter-Gather V2 done (inf)\n\n";
      patterns_4.clear();
    }
  }
#endif
  cout << "V2 4/6 done\n";
  
  // FloatArrayToCsv((double*)sum_times, 28, 6, "V2.1-scatter_gather-2M.csv");

#endif

#ifndef BM_CE
  cout << "Skipping Cycle Enumeration!\n";
  return arrow::Status::OK();
#endif

  cout << "*** Starting Cycle enumeration benchmarks ***\n";
  /*
    BENCHMARKS FOR CYCLE ENUMERATION
  */ 
  int total_cycles = 0; // for debugging

#ifdef NORMAL_BATCH
  for(auto l = 0; l < len_tw_ce; l++){ //tw
    for(auto k = 0; k < len_threads; k++){    //threads
      omp_set_num_threads(threads_counts[k]);
      t_start_g = Clock::now();
      for(int j = 0; j < num_batches; j++){
        #pragma omp parallel for private(t_start, t_end, t_delta) shared(sum_times_2, total_cycles)
        for(int i = 0; i < batch_size; i++){
          vector<u_int64_t> path;
          unordered_map<u_int64_t, vector<u_int64_t>> h;
          vector<vector<u_int64_t>> cycles;
        
          edge e = edge{uniqueId[rows[i + j*batch_size].from], 
            uniqueId[rows[i + j*batch_size].to], 
            (long)rows[i + j*batch_size].timestamp};
          path.push_back(e.from);
          path.push_back(e.to);
          // t_start = Clock::now();
          int temp = FindCycle(graph, 10, path, h, cycles, 0, e.time, ce_time_windows[l] * 3600);
          // t_end = Clock::now();
          // t_delta = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;

          // if (temp > 0 ){
          //   cout << "#"<< i << " Cycles found for " << e.from << " -> " << e.to;
          //   cout << ": " << temp << endl;
          // }
          // assert(temp == cycles.size());

          #pragma omp critical
          {
            // sum_times_2[l*len_threads + k][0] += t_delta;
            total_cycles += temp;
          }
          cycles.clear();
          h.clear();
          path.clear();
        } 
      }
      t_end_g = Clock::now();
      t_delta = std::chrono::duration<double, std::milli>(t_end_g-t_start_g).count() / 1000;
      sum_times_2[l*len_threads + k][0] = t_delta;
      cout << "(" << total_cycles << ") #thread = " << threads_counts[k] << ", tw=" << ce_time_windows[l]<< "[h]\t" << t_delta
        << "(s)\t Normal cycle enum (2048)\n\n";
    }
  }
#endif
  cout << total_cycles << endl;
  cout << "1/6 done\n";
  // omp_set_max_active_levels(2);
  total_cycles = 0;
  double t1 = 0;
#ifdef NORMAL_INF
  for(auto k = 0; k < len_tw_ce; k++){  // tw
    for(auto j = 0; j < len_threads; j++){  // threads
      total_cycles = 0;
      omp_set_num_threads(threads_counts[j]);
      t_start_g = Clock::now();

      vector<u_int64_t> path;      
      // unordered_set<u_int64_t> path_set;
      vector<unordered_set<u_int64_t>> h(uniqueId.size(), unordered_set<u_int64_t>());
      // vector<vector<u_int64_t>> h(uniqueId.size(), vector<u_int64_t>());
      // assert(h.size() == uniqueId.size());
      
      vector<vector<u_int64_t>> cycles;

      #pragma omp parallel for private(t_start, t_end, t_delta) firstprivate(path, h) shared(sum_times_2, total_cycles, cycles)
      for(int i = 0; i < batch_size_inf; i++){
        auto t = omp_get_thread_num();
        int r = i + offset;
        edge e = edge{uniqueId[rows[r].from], uniqueId[rows[r].to], (long)rows[r].timestamp};
        path.push_back(e.from);
        path.push_back(e.to);
        // path_set.insert(e.from);
        // path_set.insert(e.to);
        // t_start = Clock::now();
        int temp = FindCycle(graph, MAX_DEPTH, path, cycles, 0, e.time, ce_time_windows[k] * 3600
          , &ce_bins[t][0]
        );

        // t_end = Clock::now();
        // t_delta = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
            
        // if (temp > 0 ){
        //   cout << "#"<< i << " Cycles found for " << e.from << " -> " << e.to;
        //   cout << ": " << temp << endl;
        // }
        // assert(temp == cycles.size());

        // #pragma omp critical
        // {
        //   // sum_times_2[k*len_threads + j][1] += t_delta;
        //   total_cycles += temp;
        //   cycles.clear();
        // }
        path.clear();
        // path_set.clear();
      } 
      total_cycles = cycles.size();
      cycles.clear();
      t_end_g = Clock::now();
      t_delta = std::chrono::duration<double, std::milli>(t_end_g-t_start_g).count() / 1000;
      sum_times_2[k*len_threads + j][1] = t_delta;
      int cycles_found = 0;
      for (int j = 0; j < 11; j++) {  
        auto sum = 0;
        for(int i = 0; i < 48; i++){ // threads
          sum += ce_bins[i][j];
          ce_bins[i][j] = 0;
        }
        cout << "bin: " << j << "= " << sum << endl;
        cycles_found += sum;
      }
      cout << "(" << cycles_found << ") #threads = " << threads_counts[j] << ", tw=" << ce_time_windows[k] << "[h]\t" << t_delta
      << " (s)\t Normal Cycle enumeratin done (inf batch size)\n\n";
    }
  }
  cout << total_cycles << endl;
#endif
  int cycles_found = 0;
  // for (int j = 0; j < 11; j++) {  
  //   auto sum = 0;
  //   for(int i = 0; i < 48; i++){ // threads
  //     sum += ce_bins[i][j];
  //     ce_bins[i][j] = 0;
  //   }
  //   cout << "bin: " << j << "= " << sum << endl;
  //   cycles_found += sum;
  // }
  cout << cycles_found << "\t 2/6 done\n";
  
  total_cycles = 0;
#ifdef ARROW_BATCH
  for(auto l = 0; l < len_tw_ce; l++){ //tw
    for(auto k = 0; k < len_threads; k++){    //threads
      omp_set_num_threads(threads_counts[k]);
      t_start_g = Clock::now();
      for(int j = 0; j < num_batches; j++){
        #pragma omp parallel for private(t_start, t_end, t_delta) shared(sum_times_2, total_cycles)
        for(int i = 0; i < batch_size; i++){
          vector<u_int64_t> path;
          unordered_map<u_int64_t, vector<u_int64_t>> h;
          vector<vector<u_int64_t>> cycles;
          edge e = edge{uniqueId[rows[i + j*batch_size].from], 
            uniqueId[rows[i + j*batch_size].to], 
            (long)rows[i + j*batch_size].timestamp};
          path.push_back(e.from);
          path.push_back(e.to);

          t_start = Clock::now();
          int temp = FindCycle_V2(table, 10, path, h, cycles, 0, e.time, ce_time_windows[l] * 3600);
          t_end = Clock::now();
          t_delta = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;

          #pragma omp critical
          {
            // sum_times_2[l*len_threads + k][2] += t_delta;
            total_cycles += temp;
          }
          cycles.clear();
          h.clear();
          path.clear();
        } 
      }
      t_end_g = Clock::now();
      t_delta = std::chrono::duration<double, std::milli>(t_end_g-t_start_g).count() / 1000;
      sum_times_2[l*len_threads + k][2] = t_delta;
      cout << "(" << total_cycles << ") #thread = " << threads_counts[k] << ", tw=" << ce_time_windows[l]<< "[h]\t" << t_delta
        << "(s)\t Local Arrow cycle enum (2048)\n\n";
    }
  }
  cout << total_cycles << endl;
#endif
  cout << "3/6 done\n";

  total_cycles = 0;
  double t2 = 0;
#ifdef ARROW_INF
  for(auto k = 0; k < len_tw_ce; k++){  // tw
    for(auto j = 0; j < len_threads; j++){  // threads
      omp_set_num_threads(threads_counts[j]);
      total_cycles = 0;
      t_start_g = Clock::now();
      vector<u_int64_t> path_v1;
      // unordered_map<u_int64_t, vector<u_int64_t>> h;
      vector<unordered_set<u_int64_t>> h_v1(uniqueId.size(), unordered_set<u_int64_t>());
      vector<vector<u_int64_t>> cycles_v1;
      #pragma omp parallel for private(t_start, t_end, t_delta) firstprivate( path_v1, h_v1) shared(sum_times_2, total_cycles, cycles_v1)
      for(int i = 0; i < batch_size_inf; i++){
        auto t = omp_get_thread_num();
        int r = i + offset;
        edge e = edge{uniqueId[rows[r].from], uniqueId[rows[r].to], (long)rows[r].timestamp};

        path_v1.push_back(e.from);
        path_v1.push_back(e.to);

        // t_start = Clock::now();

        int temp_v1 = FindCycle_V1(table_v1.get(), MAX_DEPTH, path_v1, cycles_v1, 0, e.time, ce_time_windows[k] * 3600
          , &ce_bins_v1[t][0]
        );

        // t_end = Clock::now();
        // t_delta = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;

        // #pragma omp critical
        // {
        //   // sum_times_2[k*len_threads + j][3] += t_delta;
        //   total_cycles += temp;
        //   cycles.clear();
        // }
        // h.clear();
        path_v1.clear();
      } 
      total_cycles = cycles_v1.size();
      cycles_v1.clear();
      t_end_g = Clock::now();
      t_delta = std::chrono::duration<double, std::milli>(t_end_g-t_start_g).count() / 1000;
      sum_times_2[k*len_threads + j][3] = t_delta;
      int cycles_found_v1 = 0;
      for (auto j =0; j < 11; j++) {  
        auto sum_v1 =0;
        for(auto i = 0; i < 48; i++){ // threads          
          sum_v1 += ce_bins_v1[i][j];
          ce_bins_v1[i][j] = 0;
        }
        cout << "bin: " << j << "= " << sum_v1 << endl;
        cycles_found_v1 += sum_v1;
      }
      cout << "(" <<  cycles_found_v1 << ") #threads = " << threads_counts[j] << ", tw=" << ce_time_windows[k] << "[h]\t" << t_delta
        << " (s)\t Local Arrow Cycle enumeration V1 done (inf)\n\n";
    }
  }
  cout << total_cycles << endl;
#endif
#ifdef ARROW_INF
  for(auto k = 0; k < len_tw_ce; k++){  // tw
    for(auto j = 0; j < len_threads; j++){  // threads
      omp_set_num_threads(threads_counts[j]);
      total_cycles = 0;
      t_start_g = Clock::now();
      vector<u_int64_t> path, path_v1;
      // unordered_map<u_int64_t, vector<u_int64_t>> h;
      vector<unordered_set<u_int64_t>> h(uniqueId.size(), unordered_set<u_int64_t>());
      assert(h.size() == uniqueId.size());
      vector<vector<u_int64_t>> cycles;
      #pragma omp parallel for private(t_start, t_end, t_delta) firstprivate(path, h) shared(sum_times_2, total_cycles, cycles)
      for(int i = 0; i < batch_size_inf; i++){
        auto t = omp_get_thread_num();
        int r = i + offset;
        edge e = edge{uniqueId[rows[r].from], uniqueId[rows[r].to], (long)rows[r].timestamp};
        path.push_back(e.from);
        path.push_back(e.to);

        // t_start = Clock::now();
        int temp = FindCycle_V2(table.get(), MAX_DEPTH, path, cycles, 0, e.time, ce_time_windows[k] * 3600
          , &ce_bins[t][0]
        );

        // t_end = Clock::now();
        // t_delta = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;

        // #pragma omp critical
        // {
        //   // sum_times_2[k*len_threads + j][3] += t_delta;
        //   total_cycles += temp;
        //   cycles.clear();
        // }
        // h.clear();
        path.clear();
        path_v1.clear();
      } 
      total_cycles = cycles.size();
      cycles.clear();
      t_end_g = Clock::now();
      t_delta = std::chrono::duration<double, std::milli>(t_end_g-t_start_g).count() / 1000;
      sum_times_2[k*len_threads + j][3] = t_delta;
      int cycles_found = 0;
      for (auto j =0; j < 11; j++) {  
        auto sum = 0;
        for(auto i = 0; i < 48; i++){ // threads
          sum += ce_bins[i][j];
          ce_bins[i][j] = 0;
        }
        cout << "bin: " << j << "= " << sum << endl;
        cycles_found += sum;
      }
      cout << "(" << cycles_found << ") #threads = " << threads_counts[j] << ", tw=" << ce_time_windows[k] << "[h]\t" << t_delta
        << " (s)\t Local Arrow Cycle enumeration V2 done (inf)\n\n";
    }
  }
  cout << total_cycles << endl;
#endif
  cout << cycles_found << "\t 4/6 done\n";

  // FloatArrayToCsv((double*)sum_times_2, 21, 6, "cycle_enum-2M-L.csv");
  cout << total_cycles<< "\tAverage time for naive V2 cycle enum: " << t1/batch_size_inf << " seconds" << endl;
  cout << "\tAverage time for LOCAL arrow V2 cycle enum: " << t2/batch_size_inf << " seconds" << endl;
  // cout << "\tAverage time for REMOTE arrow V2: " << sum_times[5][1]/batch_size_inf << " seconds" << endl;
  
  return arrow::Status::OK();

}