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

#include "graph_benchmarks.h"
#include "tests.h"

using Clock = std::chrono::high_resolution_clock;
using TimePoint = std::chrono::time_point<Clock>;

arrow::Status OrderDataset(std::string directory, std::string input_file, std::string output_file) {
    // string input_file = "/run/media/keyvan/Crucial_X8/LI-Large.csv";
    cout << "Input file to be ordered: " << directory+input_file << endl;
    // string output_file = "/run/media/keyvan/Crucial_X8/LI-Large-ordered.csv";
    cout << "output file to be created: " << output_file << endl;
    vector<string> columns{};
    OrderedRowsToCsv(directory+input_file, columns, directory+output_file);
    return arrow::Status::OK();
}

arrow::Status TestCycleEnum() {
  vector<string> columns;
  vector<row> rows;
  unordered_map<u_int64_t, u_int64_t> uniqueId;
  string file_name = "../test.txt";
  readCSV(file_name, true, columns, rows);
  u_int64_t num_accounts = CreateUniqueId(rows, uniqueId, true);
  cout << num_accounts << endl;
  vector<unordered_map<u_int64_t, vector<long> >> graph(num_accounts);
  CreateInMemoryGraph(rows, uniqueId, graph);
  edge e = edge{1, 2, 1661984880};

  vector<unordered_map<u_int64_t, vector<long> >> r_graph(num_accounts);
  CreateReverseInMemoryGraph(rows, uniqueId, r_graph);
  // Preparation for cycle enumeration
  vector<vector<u_int64_t>> cycles;
  vector<u_int64_t> path;
  unordered_set<u_int64_t> path_set;
  vector<unordered_set<u_int64_t>> h(uniqueId.size(), unordered_set<u_int64_t>());
  vector<unordered_set<u_int64_t>> h1(uniqueId.size(), unordered_set<u_int64_t>());
  path.push_back(e.from);
  path.push_back(e.to);
  path_set.insert(e.from);
  path_set.insert(e.to);
  int temp = 0;
  for (auto t: graph) {
    cout << "\nTransactions from V" << temp++ << endl;     
    for (auto &kv: t) {
      cout << "\t" << kv.first;
    }
  }

  cout << "\nGoing inside cycle enumeration\n";
  int tmp = 0;
  // tmp = FindCycle(graph, 10, path, h1,cycles, path_set, 0, e.time, -59);
  cout << "Found " << tmp << " cycles\n";

  for(auto &c: cycles){
    for(auto a: c){
      cout << a << "->";
    }
    cout << endl;
  }

  cout << "\n\nStarting arrow table version\n";

 	arrow::Orchestrator orc;
  ARROW_RETURN_NOT_OK(orc.AddDeviceLocal(
    0, true, "127.0.0.1:6000",
    (void*)0x710000000000, 4UL*1024*1024*1024));

  ARROW_RETURN_NOT_OK(orc.InitializeServer());
  ARROW_RETURN_NOT_OK(orc.MapDevice(0));

	ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::tf_device> dev, orc.GetDevice(0));
	std::shared_ptr<arrow::MemoryPool> local_memory_pool = dev->memory_pool;

  shared_ptr<arrow::Table> graph_v2;
  ARROW_ASSIGN_OR_RAISE(graph_v2, CreateArrowInMemoryGraphV2(graph, local_memory_pool.get(), false));

  // precation clears
  path.clear();

  cycles.clear();
  path.push_back(e.from);
  path.push_back(e.to);
  cout << "\nGoing inside arrow cycle enumeration\n";
  tmp = FindCycle_V2(graph_v2.get(), 10, path, cycles, 0, e.time, -59);
  cout << "Found " << tmp << " cycles\n";

  for(auto &c: cycles){
    for(auto a: c){
      cout << a << "->";
    }
    cout << endl;
  }

  return arrow::Status::OK();
}

arrow::Status TestTableV2() {

  auto arrowBuildInfo = arrow::GetBuildInfo();
  std::cout << "Arrow version=" << arrowBuildInfo.version_string << std::endl;
 	arrow::Orchestrator orc;

  ARROW_RETURN_NOT_OK(orc.AddDeviceLocal(
    0, true, "127.0.0.1:6000",
    (void*)0x710000000000, 4UL*1024*1024*1024));

  ARROW_RETURN_NOT_OK(orc.InitializeServer());
  ARROW_RETURN_NOT_OK(orc.MapDevice(0));

	ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::tf_device> dev, orc.GetDevice(0));
	std::shared_ptr<arrow::MemoryPool> local_memory_pool = dev->memory_pool;


  vector<string> columns;
  vector<row> rows;
  unordered_map<u_int64_t, u_int64_t> uniqueId;
  // string file_name = "../test.txt";  
  // string file_name = "../test copy.txt";  
  string file_name = "../test_c.txt";
  // string file_name = "../LI-Small_Trans.csv";
  readCSV(file_name, false, columns, rows);
  u_int64_t num_accounts = CreateUniqueId(rows, uniqueId, true);
  cout << num_accounts << endl;
  vector<unordered_map<u_int64_t, vector<long> >> graph(num_accounts);
  CreateInMemoryGraph(rows, uniqueId, graph);
  vector<unordered_map<u_int64_t, vector<long> >> r_graph(num_accounts);
  CreateReverseInMemoryGraph(rows, uniqueId, r_graph);
  // int temp = 0;
  // for (auto t: graph) {
  //   cout << "\nTransactions from V" << temp++ << endl;     
  //   for (auto &kv: t) {
  //     cout << "\t" << kv.first << "\t";
  //     for (auto time: kv.second){
  //       cout << time << "\t";
  //     }
  //     cout << endl;
  //   }
  // }
  // cout << endl;
  // temp = 0;
  // for (auto t: r_graph) {
  //   cout << "\nTransactions to V" << temp++ << endl;     
  //   for (auto &kv: t) {
  //     cout << "\t" << kv.first << "\t";
  //     for (auto time: kv.second){
  //       cout << time << "\t";
  //     }
  //     cout << endl;
  //   }
  // }
  // cout << endl;

	// const uint64_t SIZE = 1024*1024; //1*1024*1024 * 100/110;
	// // arrow::MemoryPool * local_memory_pool;
	// // ARROW_RETURN_NOT_OK(arrow::thymesismalloc_memory_pool(&local_memory_pool));
 //
	// arrow::DoubleBuilder doublebuilder(local_memory_pool.get());
	// double* days_raw = (double *)malloc(SIZE*8);
	// #pragma omp parallel for
	// for (uint64_t i = 0; i < SIZE; i++) {
	// 	days_raw[i] = (double)i;
	// }
	// ARROW_RETURN_NOT_OK(doublebuilder.AppendValues(days_raw, SIZE));
 //  ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> days, doublebuilder.Finish());
 //
	// arrow::Int8Builder int8builder(local_memory_pool.get());
	// int8_t* months_raw = (int8_t *)malloc(SIZE);
	// #pragma omp parallel for
	// for (uint64_t i = 0; i < SIZE; i++) {
	// 	months_raw[i] = (int8_t)i;
	// }
	// ARROW_RETURN_NOT_OK(int8builder.AppendValues(months_raw, SIZE));
 //  ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> months, int8builder.Finish());
 //
	// arrow::UInt16Builder uint16builder(local_memory_pool.get());
	// uint16_t* years_raw = (uint16_t *)malloc(SIZE*2);
	// #pragma omp parallel for
	// for (uint64_t i = 0; i < SIZE; i++) {
	// 	years_raw[i] = (uint16_t)i;
	// }
	// ARROW_RETURN_NOT_OK(uint16builder.AppendValues(years_raw, SIZE));
 //  ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> years, uint16builder.Finish());
 //
	// std::shared_ptr<arrow::Field> field_day, field_month, field_year;
 //  std::shared_ptr<arrow::Schema> schema;
 //
	// field_day = arrow::field("Day", arrow::float64());
	// field_month = arrow::field("Month", arrow::int8());
	// field_year = arrow::field("Year", arrow::uint16());
 //  // The schema can be built from a vector of fields, and we do so here.
 //  schema = arrow::schema({field_day, field_month, field_year});
 //
	// std::shared_ptr<arrow::RecordBatch> rbatch = arrow::RecordBatch::Make(schema, SIZE, {days, months, years});
	// std::cout << rbatch->ToString();

  shared_ptr<arrow::Table> graph_v2, r_graph_v2;
  ARROW_ASSIGN_OR_RAISE(graph_v2, CreateArrowInMemoryGraphV2(graph, local_memory_pool.get(), false, true));
  ARROW_ASSIGN_OR_RAISE(r_graph_v2, CreateArrowInMemoryGraphV2(r_graph, local_memory_pool.get(), true, true));
    
  shared_ptr<arrow::Table> graph_v1, r_graph_v1;
  ARROW_ASSIGN_OR_RAISE(graph_v1, CreateArrowInMemoryGraphV1(graph, local_memory_pool.get(), false, true));
  ARROW_ASSIGN_OR_RAISE(r_graph_v1, CreateArrowInMemoryGraphV1(r_graph, local_memory_pool.get(), true, true));
  // return arrow::Status::OK();

  /*
  auto tmp2 = static_pointer_cast<arrow::UInt64Array>(graph_v2->column(0)->chunk(0)); 

  cout << tmp2->length() << endl;
  const uint64_t* source_1 = tmp2->raw_values();

  auto tmp = static_pointer_cast<arrow::ListArray>(graph_v2->column(1)->chunk(0)); 
  cout << tmp->values()->length() << endl;
  auto temp2 = static_pointer_cast<arrow::UInt64Array>(tmp->values());
  auto target_1 = temp2->raw_values();
  
  tmp = static_pointer_cast<arrow::ListArray>(graph_v2->column(2)->chunk(0)); 
  cout << tmp->values()->length() << endl;
  auto temp3 = static_pointer_cast<arrow::ListArray>(tmp->values());
  auto temp31 = static_pointer_cast<arrow::Int64Array>(temp3->values());
  auto time_1 = temp31->raw_values();

  
  // auto remote_graph = make_shared<RemoteGraph>(RemoteGraph{source_1, target_1, time_1});
  tmp2 = static_pointer_cast<arrow::UInt64Array>(r_graph_v2->column(0)->chunk(0)); 

  cout << tmp2->length() << endl;
  const uint64_t* target_2 = tmp2->raw_values();

  tmp = static_pointer_cast<arrow::ListArray>(r_graph_v2->column(1)->chunk(0)); 
  cout << tmp->values()->length() << endl;
  temp2 = static_pointer_cast<arrow::UInt64Array>(tmp->values());
  auto source_2 = temp2->raw_values();
  
  tmp = static_pointer_cast<arrow::ListArray>(r_graph_v2->column(2)->chunk(0)); 
  cout << tmp->values()->length() << endl;
  temp3 = static_pointer_cast<arrow::ListArray>(tmp->values());
  temp31 = static_pointer_cast<arrow::Int64Array>(temp3->values());
  auto time_2 = temp31->raw_values();

  // auto r_remote_graph = make_shared<RemoteGraph>(RemoteGraph{source_2, target_2, time_2});

  tmp = static_pointer_cast<arrow::ListArray>(graph_v2->column(3)->chunk(0)); 
  cout << tmp->values()->length() << endl;
  */

  edge e1 = {3, 4, 1661984880 };
  vector<SCPattern> p= {};
  long time_window = 60;
  DetectScatterGather_V2(e1, graph, r_graph, p, time_window);
  cout << "found: " << p.size() << endl;
  for(auto a: p) {
    std::cout << a.from << "->" << a.to << " with I= " << a.I << std::endl;
  }
  p.clear();
  DetectScatterGather_V1(graph_v1, r_graph_v1, e1, p, time_window);
  cout << "found via V1: " << p.size() << endl;
  for(auto a: p) {
    std::cout << a.from << "->" << a.to << " with I= " << a.I << std::endl;
  }
  p.clear();
  DetectScatterGather_V2(graph_v2, r_graph_v2, e1, p, time_window);
  cout << "found via V2: " << p.size() << endl;
  for(auto a: p) {
    std::cout << a.from << "->" << a.to << " with I= " << a.I << std::endl;
  }
  
  return arrow::Status::OK();
}

arrow::Status RunMain() {

  auto arrowBuildInfo = arrow::GetBuildInfo();
  
  std::cout << "Arrow version=" << arrowBuildInfo.version_string << std::endl;
 	arrow::Orchestrator orc;

	// ARROW_RETURN_NOT_OK(orc.AddDeviceFile(
	// 	0, true, "127.0.0.1:6000", 
	// 	(void*)0x710000000000, 100*64*16384, std::string("./mapping0")));

  ARROW_RETURN_NOT_OK(orc.AddDeviceLocal(
    0, true, "127.0.0.1:6000",
    (void*)0x7100'0000'0000, 4UL*1024*1024*1024));

  ARROW_RETURN_NOT_OK(orc.InitializeServer());
  ARROW_RETURN_NOT_OK(orc.MapDevice(0));

	ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::tf_device> dev, orc.GetDevice(0));
	std::shared_ptr<arrow::MemoryPool> local_memory_pool = dev->memory_pool;

  // Everything above here HAS BEEN made into an automatic parser from txt

  // Everthing from here is for Scatter-Gather recognition algorithm

  // std::vector<SCPattern> patterns;
  u_int64_t u, v;
  u = 3;
  v = 5;
  edge e = edge{u, v};
  vector<string> columns;
  vector<row> rows;
  unordered_map<u_int64_t, u_int64_t> uniqueId;

  string file_name = "../LI-Small_Trans.csv";
  readCSV(file_name, true, columns, rows);
  u_int64_t num_accounts = CreateUniqueId(rows, uniqueId, false);
  vector<unordered_map<u_int64_t, vector<long> >> graph(num_accounts);
  CreateInMemoryGraph(rows, uniqueId, graph);

  vector<unordered_map<u_int64_t, vector<long> >> r_graph(num_accounts);
  CreateReverseInMemoryGraph(rows, uniqueId, r_graph);

  TimePoint t_start, t_end, t_start_g, t_end_g;
  double t_delta, t_v2;
  // t_start = Clock::now();
  // for(int i = 0; i < 50; i++){
  //   edge e = edge{uniqueId[rows[i].from], uniqueId[rows[i].to]};
  //   DetectScatterGather(e, graph, patterns);    
  // }
  // t_end = Clock::now();
  // t_delta1 = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;

  std::shared_ptr<arrow::Table> table, r_table;
  ARROW_ASSIGN_OR_RAISE(table, CreateArrowInMemoryGraphV2(graph, local_memory_pool.get(), false));
  // Doesn't show in Heaptrack
  // table =  CreateArrowInMemoryGraph(graph, local_memory_pool.get()).MoveValueUnsafe();
  // ARROW_ASSIGN_OR_RAISE(r_table, CreateReverseArrowInMemoryGraph(r_graph, local_memory_pool.get()));
  ARROW_ASSIGN_OR_RAISE(r_table, CreateArrowInMemoryGraphV2(r_graph, local_memory_pool.get(), true));

  // auto list_array = std::static_pointer_cast<arrow::ListArray>(table->column(1)->chunk(0));
  // auto list_array_values = std::static_pointer_cast<arrow::UInt64Array>(list_array->values());
  // const u_int64_t* vector_t = list_array_values->raw_values();

  // for(size_t i = 0; i < table->num_rows(); i++){
  //   std::cout << "\n\nThis is vector in row " << i << " :" << std::endl;
  //   const u_int64_t* begin = vector_t + list_array->value_offset(i);
  //   const u_int64_t* end = vector_t + list_array->value_offset(i+1);
  //   std::cout << "Size list: " << end-begin << std::endl;
  //   std::vector<u_int64_t> new_temp(begin, end);
  //   for(auto j=0; j < (end - begin); j++){
  //     std::cout << new_temp[j] << "\t";
  //   }
  // }

  // std::cout << "Done printing table target rows\n\n";

  // DetectScatterGather(table, e, patterns);
  
  // std::cout << "input edge: " << u << " -> " << v << std::endl;
  // std::cout << patterns.size() << std::endl;
  // for(auto a: patterns) {
  //   std::cout << a.from << "->" << a.to << " with I= " << a.I << std::endl;
  // }

  // vector<SCPattern> patterns_2, patterns_3, patterns_4;
  double sum_times[4] = {0};
  int tmp1 = 0, tmp2 = 0;
  // t_start = Clock::now();
  int batch_size = 100000;
  long window_size = 72*3600;
  
  vector<SCPattern> patterns, patterns_2, patterns_3, patterns_4;
  // #pragma omp parallel for private(sum_times, tmp1, tmp2, t_start, t_end, t_delta)
  // Old: to run all algorithms in a single for loop
  // for(int i = 0; i < batch_size; i++){
  // t_start_g = Clock::now();
  // #pragma omp parallel for private(t_start, t_end, t_delta) shared(sum_times)
  // for(int i = 0; i < batch_size; i++){
  //   // vector<SCPattern> patterns, patterns_2, patterns_3, patterns_4;
  //   edge e = edge{uniqueId[rows[i].from], uniqueId[rows[i].to]};
  //   // if (i % 100 == 0)
  //     // cout << "\n\n***** #" << i << " Checking edge: " << e.from << " -> " << e.to << endl;
  //   // cout << "Normal debugging: \n";
  //   t_start = Clock::now();
  //   DetectScatterGather(e, graph, patterns);
  //   t_end = Clock::now();
  //   t_delta = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
  //   #pragma omp critical
  //   {
  //     sum_times[0] += t_delta;
  //   }
    
  //   // cout << "Time for naive: " << t_delta << " seconds" << endl;
    
  //   // cout << "*Results:\nNormal: "<< patterns.size() << "\n";
  //   // tmp1 = patterns.size();
  //   // for (auto t: patterns){
  //   //   cout << t.from << " -> " << t.to << " with I = " << t.I << endl;
  //   // }
  // }
  // t_end_g = Clock::now();
  // t_delta = std::chrono::duration<double, std::milli>(t_end_g-t_start_g).count() / 1000;
  // cout << "Total real time for normal version: " << t_delta << " seconds\n";
  
  cout << "Num threads at level 0: " << omp_get_max_active_levels() << endl;
  omp_set_num_threads(20);
  int temp1=0, temp2 = 0;
  t_start_g = Clock::now();
  #pragma omp parallel for private(t_start, t_end, t_delta) shared(patterns_2, sum_times, temp1)
  for(int i = 0; i < batch_size; i++){
    // cout << "Thread " << omp_get_thread_num() << "/" << omp_get_num_threads() << endl;
    vector<u_int64_t> path;
    unordered_map<u_int64_t, vector<u_int64_t>> h;
    vector<vector<u_int64_t>> cycles;
  
    edge e = edge{uniqueId[rows[i].from], uniqueId[rows[i].to], (long)rows[i].timestamp};
    path.push_back(e.from);
    path.push_back(e.to);
    temp1 = patterns_2.size();

    t_start = Clock::now();
    DetectScatterGather_V2(e, graph, r_graph, patterns_2, window_size);
    // int temp = FindCycle(graph, 10, path, h, cycles, 0, e.time, window_size);
    // if (temp1 != patterns_2.size()){
    //   cout << "#" << i << ": " << e.from << "(" << rows[i].from << ") -> ()" << e.to << "(" << rows[i].to << ")\n";
    //   // cout << "trans time: " << e.time << endl;
    //   for (auto t: patterns_2){
    //     cout << t.from << " -> " << t.to << " with I = " << t.I << endl;
    //   }
    // }    
    
    t_end = Clock::now();
    t_delta = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
    // if (temp > 0 ){
    //   cout << "#"<< i << " Cycles found for " << e.from << " -> " << e.to;
    //   cout << ": " << temp << endl;
    // }
    // assert(temp == cycles.size());

    #pragma omp critical
    {
      sum_times[1] += t_delta;
      // temp1 += cycles.size();
    }
    cycles.clear();
    h.clear();

    // cout << "Time for naive V2: " << t_delta << " seconds" << endl;

    // cout << "#" << i << "\tNormal V2: "<< patterns_2.size() << endl;
    // cout << e.from << "->" << e.to << endl;
    // tmp2 = patterns_2.size();
    // for (auto t: patterns_2){
    //   cout << t.from << " -> " << t.to << " with I = " << t.I << endl;
    // }
    // patterns_2.clear();
  } 
  t_end_g = Clock::now();
  t_v2 = std::chrono::duration<double, std::milli>(t_end_g-t_start_g).count() / 1000;
  cout << "\n(" << patterns_2.size() << ")\tNormal done!\n\n";

  // t_start_g = Clock::now();
  // #pragma omp parallel for private(t_start, t_end, t_delta) shared(sum_times)
  // for(int i = 0; i < batch_size; i++){
  //   edge e = edge{uniqueId[rows[i].from], uniqueId[rows[i].to]};
  //   t_start = Clock::now();
  //   // cout << "Arrow debugging: \n";
  //   DetectScatterGather(table, e, patterns_3);    
  //   t_end = Clock::now();
  //   t_delta = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
  //   #pragma omp critical
  //   {
  //     sum_times[2] += t_delta;
  //   }

  //   // cout << "Time for arrow: " << t_delta << " seconds" << endl;
    
  //   // cout << "Arrow: "<< patterns_3.size()-tmp2 << endl;
  //   // tmp2 = patterns_3.size();
  //   // for (auto t: patterns_3){
  //   //   cout << t.from << " -> " << t.to << " with I = " << t.I << endl;
  //   // }
  // }
  // t_end_g = Clock::now();
  // t_delta = std::chrono::duration<double, std::milli>(t_end_g-t_start_g).count() / 1000;
  // cout << "Total real time for arrow: " << t_delta << " seconds\n";
  omp_set_num_threads(20);

  t_start_g = Clock::now();
  #pragma omp parallel for private(t_start, t_end, t_delta) shared(patterns_4, sum_times, temp2)
  for(int i = 0; i < batch_size; i++){
    // cout << "Thread " << omp_get_thread_num() << "/" << omp_get_num_threads() << endl;

    vector<u_int64_t> path;
    unordered_map<u_int64_t, vector<u_int64_t>> h;
    vector<vector<u_int64_t>> cycles;
    edge e = edge{uniqueId[rows[i].from], uniqueId[rows[i].to], (long)rows[i].timestamp};
    path.push_back(e.from);
    path.push_back(e.to);
    temp1 = patterns_4.size();
    t_start = Clock::now();
    DetectScatterGather_V2(table, r_table, e, patterns_4, window_size);    
    // int temp = FindCycle_V2(table, 10, path, h, cycles, 0, e.time, window_size);
    t_end = Clock::now();
    t_delta = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
    // if (temp1 != patterns_4.size()){
    //   cout << "#" << i << ": " << e.from << "(" << rows[i].from << ") -> ()" << e.to << "(" << rows[i].to << ")\n";
    //   for (auto t: patterns_4){
    //     cout << t.from << " -> " << t.to << " with I = " << t.I << endl;
    //   }
    // }  
    // if (temp > 0 ){
    //   cout << "#"<< i << " Cycles found for " << e.from << " -> " << e.to;
    //   cout << ": " << temp << endl;
    // }
    // assert(temp == cycles.size());

    #pragma omp critical
    {
      sum_times[3] += t_delta;
      // temp2 += cycles.size();
    }
    cycles.clear();
    h.clear();
    // cout << "Time for arrow V2: " << t_delta << " seconds" << endl;

    // cout << "#" << i << "\tArrow V2: "<< patterns_4.size() << endl;
    // cout << e.from << "->" << e.to << endl;
    // tmp2 = patterns_4.size();
    // for (auto t: patterns_4){
    //   cout << t.from << " -> " << t.to << " with I = " << t.I << endl;
    // }
    // patterns_4.clear();
  } 
  t_end_g = Clock::now();
  t_delta = std::chrono::duration<double, std::milli>(t_end_g-t_start_g).count() / 1000;
  cout << "\n(" << patterns_4.size() << ")\tArrow done!\n\n";

  cout << patterns_2.size() << "\tTotal real time for normal V2: " << t_v2 << " seconds\n";
  cout << patterns_4.size() << "\tTotal real time for arrow V2: " << t_delta << " seconds\n";
    
    // #pragma omp critical
    // {
    cout << "Number of patterns found: " << patterns_4.size() << endl;
    // assert(patterns.size() == patterns_2.size());
    // assert(patterns.size() == patterns_3.size());
    // assert(patterns_2.size() == patterns_4.size());
    // patterns.clear();
    // patterns_2.clear();
    // patterns_3.clear();
    // patterns_4.clear();
    // }
  // }
  // t_end = Clock::now();
  // t_delta2 = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;

  // cout << "Average time for naive: " << sum_times[0]/batch_size << " seconds" << endl;
  // assert(temp1 == temp2);
  cout << temp1 <<"\tAverage time for naive V2: " << sum_times[1]/batch_size << " seconds" << endl;
  // cout << "Average time for arrow: " << sum_times[2]/batch_size << " seconds" << endl;
  cout << temp2 << "\tAverage time for arrow V2: " << sum_times[3]/batch_size << " seconds" << endl;

  // assert(patterns.size() == patterns_2.size());
  // for (int i = 0 ; i < patterns.size(); i++){
  //   assert(patterns[i].from == patterns_2[i].from);
  //   assert(patterns[i].I == patterns_2[i].I);
  //   assert(patterns[i].to == patterns_2[i].to);
  // }

  // // Access the list at a specific row index
  // auto offset = list_array->value_offset(3);
  // auto length = list_array->value_length(3);

  // // Retrieve the elements as an ArraySlice
  // std::shared_ptr<arrow::Array> values = list_array->values()->Slice(offset, length);
  // std::cout << values->ToString() << std::endl;


  return arrow::Status::OK();

}

int main() {
  // arrow::Status st = RunMain();
  // arrow::Status st = TestCycleEnum();
  // arrow::Status st = TestTableV2();
  // arrow::Status st = RunBenchmarks();
  // arrow::Status st = OrderDataset("/home/keyvan-fedora/Downloads/", "HI-Large_Trans.csv", "HI-Large-Full-ordered.csv");
  // arrow::Status st = TestGraphManager();
  arrow::Status st = TestGraphManagerGrpc();
  if (!st.ok()) {
    std::cerr << st << std::endl;
    std::cout << "Exiting suddently!\n";
    return 1;
  }
  std::cout << "Exiting gracefully!\n";
  return 0;
}

