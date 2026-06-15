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

#include "tests_p9.h"

// #define NORMAL_BATCH
//  #define NORMAL_INF
// #define ARROW_BATCH
#define ARROW_INF

#define BM_SG
// #define BM_CE

#define MAX_DEPTH 10


#ifndef align_up
	#define align_up(num, align) (((num) + ((align)-1)) & ~((align)-1))
#endif

using Clock = std::chrono::high_resolution_clock;
using TimePoint = std::chrono::time_point<Clock>;

arrow::Status CreateRemoteGraph(const shared_ptr<arrow::Table>& graph, shared_ptr<RemoteGraph>& remote_graph, arrow::MemoryPool* pool, bool reverse_graph) {
  long size = 0;

  auto col_1 = static_pointer_cast<arrow::UInt64Array>(graph->column(0)->chunk(0));
  auto col_1_raw = col_1->raw_values();
  size = align_up(col_1->length()*8, 128)/8;
  ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Buffer> first_buffer, AllocateBuffer(size*8, pool));
	uint64_t* first_buffer_data = (uint64_t*)first_buffer->mutable_data();
  for (int i = 0; i < col_1->length(); i++) {
    first_buffer_data[i] = col_1_raw[i];
  }
  std::shared_ptr<arrow::ArrayData> first_ad = arrow::ArrayData::Make(arrow::uint64(), size, {nullptr, first_buffer});
	std::shared_ptr<arrow::Array> first_remote = MakeArray(first_ad);
  auto t = static_pointer_cast<arrow::UInt64Array>(first_remote)->raw_values();
  cout << "\tFirst column initialized!\n";
  

  auto col_2 = static_pointer_cast<arrow::ListArray>(graph->column(1)->chunk(0));
  auto col_2_inner = static_pointer_cast<arrow::UInt64Array>(col_2->values());
  auto col_2_raw = col_2_inner->raw_values();
  size = align_up(col_2_inner->length()*8, 128)/8;
  ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Buffer> second_buffer, AllocateBuffer(size*8, pool));
	uint64_t* second_buffer_data = (uint64_t*)second_buffer->mutable_data();
  for (int i = 0; i < col_2_inner->length(); i++) {
    second_buffer_data[i] = col_2_raw[i];
  }
  std::shared_ptr<arrow::ArrayData> second_ad = arrow::ArrayData::Make(arrow::uint64(), size, {nullptr, second_buffer});
	std::shared_ptr<arrow::Array> second_remote = MakeArray(second_ad);
  // remote_graph->target_array = static_pointer_cast<arrow::UInt64Array>(second_remote); 
  cout << "\tSecond column initialized!\n";


  auto col_3 = static_pointer_cast<arrow::ListArray>(graph->column(2)->chunk(0));
  auto col_3_inner_1 = static_pointer_cast<arrow::ListArray>(col_3->values());
  auto col_3_inner_2 = static_pointer_cast<arrow::Int64Array>(col_3_inner_1->values());
  auto col_3_raw = col_3_inner_2->raw_values();
  size = align_up(col_3_inner_2->length()*8, 128)/8;
  ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Buffer> third_buffer, AllocateBuffer(size*8, pool));
	int64_t* third_buffer_data = (int64_t*)third_buffer->mutable_data();
  for (int i = 0; i < col_3_inner_2->length(); i++) {
    third_buffer_data[i] = col_3_raw[i];
  }
  std::shared_ptr<arrow::ArrayData> third_ad = arrow::ArrayData::Make(arrow::int64(), size, {nullptr, third_buffer});
	std::shared_ptr<arrow::Array> third_remote = MakeArray(third_ad);
  // remote_graph->time_array = static_pointer_cast<arrow::Int64Array>(third_remote);
  cout << "\tThird column initialized!\n";
  auto c = static_pointer_cast<arrow::Int64Array>(third_remote)->raw_values();
  for (auto i=0; i < col_3_inner_2->length(); i++){
    cout << c[i] << "\t";
    if (i == 20) break;
  }
  // if (reverse_graph) {
  //   remote_graph->target = remote_graph->source_array->raw_values();
  //   remote_graph->source = remote_graph->target_array->raw_values();
  // } else {
  //   remote_graph->source = remote_graph->source_array->raw_values();
  //   cout << "Problem 1 \n";
  //   remote_graph->target = remote_graph->target_array->raw_values();
  //   cout << "Problem 2 \n";
  // }
  // remote_graph->time = remote_graph->time_array->raw_values();
  // cout << "Problem 3 \n";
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
  edge e = edge{3, 2, 1661984880};

  vector<unordered_map<u_int64_t, vector<long> >> r_graph(num_accounts);
  CreateReverseInMemoryGraph(rows, uniqueId, r_graph);
  // Preparation for cycle enumeration
  vector<vector<u_int64_t>> cycles;
  vector<u_int64_t> path;
  unordered_map<u_int64_t, vector<u_int64_t>> h;
  path.push_back(e.from);
  path.push_back(e.to);

  int temp = 0;
  for (auto t: graph) {
    cout << "\nTransactions from V" << temp++ << endl;     
    for (auto &kv: t) {
      cout << "\t" << kv.first;
    }
  }

  cout << "\nGoing inside cycle enumeration\n";
  int tmp = 0;
  // int tmp = FindCycle(graph, 4, path, h, cycles, 0, e.time, 59);
  cout << "Found " << tmp << " cycles\n";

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
  h.clear();
  cycles.clear();
  path.push_back(e.from);
  path.push_back(e.to);
  cout << "\nGoing inside arrow cycle enumeration\n";
  // tmp = FindCycle(graph_v2.get(), 4, path, h, cycles, 0, e.time, 59);
  cout << "Found " << tmp << " cycles\n";

  return arrow::Status::OK();
}

arrow::Status TestTableV2() {

  auto arrowBuildInfo = arrow::GetBuildInfo();
  std::cout << "Arrow version=" << arrowBuildInfo.version_string << std::endl;
 	arrow::Orchestrator orc;

  // ARROW_RETURN_NOT_OK(orc.AddDeviceLocal(
  //   0, true, "127.0.0.1:6000",
  //   (void*)0x710000000000, 4UL*1024*1024*1024));

  // ARROW_RETURN_NOT_OK(orc.InitializeServer());
  // ARROW_RETURN_NOT_OK(orc.MapDevice(0));

  ARROW_RETURN_NOT_OK(orc.AddDeviceLocal(
    0, true, "0.0.0.0:6000",
    (void*)0x900000000000, 31UL*1024*1024*1024));
  ARROW_RETURN_NOT_OK(orc.MapDevice(0));

  ARROW_RETURN_NOT_OK(orc.AddDeviceFile(
    1, false, "172.20.26.88:6001",
    (void*)0xB00000000000, 31UL*1024*1024*1024, std::string("/dev/mishmem-s1")
  ));
  ARROW_RETURN_NOT_OK(orc.MapDevice(1));
  
  ARROW_RETURN_NOT_OK(orc.InitializeServer());
  orc.WaitAllDevicesOnline();

	// ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::tf_device> dev, orc.GetDevice(0));
	// std::shared_ptr<arrow::MemoryPool> local_memory_pool = dev->memory_pool;
  arrow::MemoryPool* local_memory_pool;
  ARROW_RETURN_NOT_OK(arrow::thymesismalloc_memory_pool(&local_memory_pool));

  ARROW_ASSIGN_OR_RAISE(shared_ptr<arrow::tf_device> dev_remote, orc.GetDevice(1));
  std::shared_ptr<arrow::MemoryPool> remote_memory_pool = dev_remote->memory_pool;

  vector<string> columns;
  vector<row> rows;
  unordered_map<u_int64_t, u_int64_t> uniqueId;
  // string file_name = "../test.txt";  
  string file_name = "../test_c.txt";  
  // string file_name = "../LI-Small.csv";
  readCSV(file_name, false, columns, rows);
  u_int64_t num_accounts = CreateUniqueId(rows, uniqueId, true);
  cout << num_accounts << endl;
  // for (auto r: rows){
  //   cout << r.from << "->" << r.to << ": " << r.timestamp << endl;
  // }
  vector<unordered_map<u_int64_t, vector<long> >> graph(num_accounts);
  CreateInMemoryGraph(rows, uniqueId, graph);
  vector<unordered_map<u_int64_t, vector<long> >> r_graph(num_accounts);
  CreateReverseInMemoryGraph(rows, uniqueId, r_graph);
  // int temp = 0;
  // for (auto t: graph) {
  //   cout << "\nTransactions from V" << temp++ << endl;     
  //   for (auto &kv: t) {
  //     cout << "\t" << kv.first;
  //   }
  // }
  // cout << endl;
  // temp = 0;
  // for (auto t: r_graph) {
  //   cout << "\nTransactions to V" << temp++ << endl;     
  //   for (auto &kv: t) {
  //     cout << "\t" << kv.first;
  //   }
  // }
  // cout << endl;

  shared_ptr<arrow::Table> graph_v2, r_graph_v2;
  ARROW_ASSIGN_OR_RAISE(graph_v2, CreateArrowInMemoryGraphV2(graph, local_memory_pool, false, true));
  // ARROW_ASSIGN_OR_RAISE(r_graph_v2, CreateArrowInMemoryGraphV2(r_graph, local_memory_pool, true));
  ARROW_RETURN_NOT_OK(waitFor(STATE_LOCAL_INIT_DONE));
  cout << "\n\n***** Starting Remote initialization *****\n\n";
  // std::shared_ptr<arrow::Table> remote_table, remote_r_table;
  // ARROW_ASSIGN_OR_RAISE(remote_table, CreateArrowInMemoryGraphV2(graph, remote_memory_pool.get(), false, true));
  // cout << "***** Init remote graph successful! *****\n\n";
  ARROW_RETURN_NOT_OK(waitFor(STATE_REMOTE_INIT_DONE));
	ARROW_RETURN_NOT_OK(waitFor(STATE_POST_INIT));
	ARROW_RETURN_NOT_OK(waitFor(STATE_FILL1_DONE));
  // ARROW_ASSIGN_OR_RAISE(remote_r_table, CreateArrowInMemoryGraphV2(r_graph, remote_memory_pool.get(), true, true));

  // auto tmp = static_pointer_cast<arrow::ListArray>(graph_v2->column(1)->chunk(0));
  // auto tmp2 = static_pointer_cast<arrow::UInt64Array>(tmp->values());
  // auto tmp3 = tmp2->raw_values();
  int64_t size = 0; //align_up(tmp2->length()*8, 128)/8;
	// std::shared_ptr<arrow::UInt64Builder> targets_builder = std::make_shared<arrow::UInt64Builder>(remote_memory_pool.get());
  // ARROW_RETURN_NOT_OK(targets_builder->AppendValues(tmp3, size));
  // ARROW_ASSIGN_OR_RAISE(shared_ptr<arrow::Array> targets, targets_builder->Finish());
  
  // cout << size << " Size 1st col: "<< tmp2->length() << endl;
  // for (auto i=0; i < tmp2->length(); i++){
  //   cout << tmp3[i] << "\t";
  //   if (i == 20) break;
  // }
  cout << "\n\n***** Init REVERSE remote graph! *****\n\n";


  ARROW_ASSIGN_OR_RAISE(r_graph_v2, CreateArrowInMemoryGraphV2(r_graph, local_memory_pool, true, true));
  auto tmp = static_pointer_cast<arrow::ListArray>(r_graph_v2->column(2)->chunk(0));
  auto temp2 = static_pointer_cast<arrow::ListArray>(tmp->values());
  auto temp3 = static_pointer_cast<arrow::Int64Array>(temp2->values());
  auto a_raw = temp3->raw_values();
  cout << " Size 3rd col: "<< temp3->length() << endl;
  for (auto i=0; i < temp3->length(); i++){
    cout << a_raw[i] << "\t";
    if (i == 20) break;
  }
  cout << "\nSTILL BEFORE 2ND REMOTE INTI!!!\n\n";
  // std::shared_ptr<arrow::Int64Builder> times_builder = std::make_shared<arrow::Int64Builder>(remote_memory_pool.get());
  // ARROW_RETURN_NOT_OK(times_builder->AppendValues(temp3, tmp->length()));
  // ARROW_ASSIGN_OR_RAISE(shared_ptr<arrow::Array> times, times_builder->Finish());

  size = align_up(temp3->length()*8, 128)/8;
  ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Buffer> times_buffer, AllocateBuffer(size * 8, local_memory_pool));
	int64_t* times_buffer_data = (int64_t*)times_buffer->mutable_data();
  for (int i = 0; i < temp3->length(); i++) {
    times_buffer_data[i] = a_raw[i];
  }
	std::shared_ptr<arrow::ArrayData> times_ad = arrow::ArrayData::Make(arrow::int64(), size, {nullptr, times_buffer});
	std::shared_ptr<arrow::Array> remote_times = MakeArray(times_ad);
  auto t = static_pointer_cast<arrow::Int64Array>(remote_times);
  // for (auto i=0; i < temp3->length(); i++){
  //   cout << t->Value(i) << "\t";
  //   if (i == 20) break;
  // }


  // edge e1 = {0, 3, 10 };
  // vector<SCPattern> p= {};
  // DetectScatterGather_V2(graph_v2, r_graph_v2, e1, p);
  // cout << "found: " << p.size() << endl;
 	ARROW_RETURN_NOT_OK(waitFor(STATE_FILL1_DONEWAIT));
	ARROW_RETURN_NOT_OK(waitFor(STATE_FILL3_DONE));
  ARROW_RETURN_NOT_OK(waitFor(STATE_PRE_PROG_END));
  cout << "\nDone 2nd remote init!!!\n\n";

  shared_ptr<RemoteGraph> remote_graph, r_remote_graph;
  ARROW_RETURN_NOT_OK(CreateRemoteGraph(graph_v2, remote_graph, remote_memory_pool.get(), false));
  cout << "Remote graph success!\n\n";

  // auto temp = static_pointer_cast<arrow::UInt64Array>(graph_v2->column(0)->chunk(0));
  // auto tmp1 = temp->raw_values();
  // ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Buffer> first_buffer, AllocateBuffer(temp->length()*8, remote_memory_pool.get()));
	// uint64_t* first_buffer_data = (uint64_t*)first_buffer->mutable_data();
  // for (int i = 0; i < temp->length(); i++) {
  //   first_buffer_data[i] = tmp1[i];
  // }
  // std::shared_ptr<arrow::ArrayData> first_ad = arrow::ArrayData::Make(arrow::uint64(), temp->length(), {nullptr, first_buffer});
	// std::shared_ptr<arrow::Array> first_remote = MakeArray(first_ad);
  // auto c1 = static_pointer_cast<arrow::UInt64Array>(first_remote)->raw_values();

  

  // auto temp1 = static_pointer_cast<arrow::ListArray>(graph_v2->column(1)->chunk(0));
  // auto temp21 = static_pointer_cast<arrow::UInt64Array>(temp1->values())->raw_values();
  // ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Buffer> second_buffer, AllocateBuffer(temp1->length()*8, remote_memory_pool.get()));
	// uint64_t* second_buffer_data = (uint64_t*)second_buffer->mutable_data();
  // for (int i = 0; i < temp1->length(); i++) {
  //   second_buffer_data[i] = temp21[i];
  // }
  // std::shared_ptr<arrow::ArrayData> second_ad = arrow::ArrayData::Make(arrow::uint64(), temp1->length(), {nullptr, second_buffer});
	// std::shared_ptr<arrow::Array> second_remote = MakeArray(second_ad);
  // auto c2 = static_pointer_cast<arrow::UInt64Array>(second_remote)->raw_values();



  // auto temp4 = static_pointer_cast<arrow::ListArray>(graph_v2->column(2)->chunk(0));
  // auto temp30 = static_pointer_cast<arrow::ListArray>(temp4->values());
  // auto temp31 = static_pointer_cast<arrow::Int64Array>(temp30->values())->raw_values();
  // ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Buffer> third_buffer, AllocateBuffer(temp4->length()*8, remote_memory_pool.get()));
	// int64_t* third_buffer_data = (int64_t*)third_buffer->mutable_data();
  // for (int i = 0; i < temp4->length(); i++) {
  //   third_buffer_data[i] = temp31[i];
  // }
  // std::shared_ptr<arrow::ArrayData> third_ad = arrow::ArrayData::Make(arrow::int64(), temp4->length(), {nullptr, third_buffer});
	// std::shared_ptr<arrow::Array> third_remote = MakeArray(third_ad);
  // auto c3 = static_pointer_cast<arrow::Int64Array>(third_remote)->raw_values();

  // remote_graph->source = c1;
  // remote_graph->target = c2;
  // remote_graph->time = c3;

  ARROW_RETURN_NOT_OK(CreateRemoteGraph(r_graph_v2, r_remote_graph, remote_memory_pool.get(), true));
  cout << "Remote Reverse graph success!\n\n";


  ARROW_RETURN_NOT_OK(waitFor(STATE_PROG_DONE));

  ARROW_RETURN_NOT_OK(orc.ShutdownServer());
  return arrow::Status::OK();
}

arrow::Status RunBenchmarks() {

  auto arrowBuildInfo = arrow::GetBuildInfo();
  
  std::cout << "Arrow version=" << arrowBuildInfo.version_string << std::endl;
 	arrow::Orchestrator orc;
  std::cout << "Number of OMP Threads: " << omp_get_num_threads() << endl;
	// ARROW_RETURN_NOT_OK(orc.AddDeviceFile(
	// 	0, true, "127.0.0.1:6000", 
	// 	(void*)0x710000000000, 100*64*16384, std::string("./mapping0")));

  ARROW_RETURN_NOT_OK(orc.AddDeviceLocal(
    0, true, "0.0.0.0:6000",
    (void*)0x900000000000, 31UL*1024*1024*1024));
  ARROW_RETURN_NOT_OK(orc.MapDevice(0));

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


  vector<string> columns;
  vector<row> rows;
  unordered_map<u_int64_t, u_int64_t> uniqueId;
  cout << "Started reading data!\n";

  //string file_name = "/tmp/LI-Small.csv";
  //string file_name = "/tmp/LI-Large.csv";
  // string file_name = "/tmp/LI-Large-ordered.csv";
  string file_name = "../LI-Large-ordered.csv";
  // string file_name = "/tmp/LI-Small-ordered.csv";
  readCSV(file_name, true, columns, rows);
  cout << "Finished reading data! " << file_name << "\n";
  u_int64_t num_accounts = CreateUniqueId(rows, uniqueId, false);
  vector<unordered_map<u_int64_t, vector<long> >> graph(num_accounts);
  CreateInMemoryGraph(rows, uniqueId, graph);

  vector<unordered_map<u_int64_t, vector<long> >> r_graph(num_accounts);
  CreateReverseInMemoryGraph(rows, uniqueId, r_graph);

  TimePoint t_start, t_end, t_start_g, t_end_g;
  double t_delta, t_v2;

  std::shared_ptr<arrow::Table> table, r_table, table_v1, r_table_v1;
  shared_ptr<RemoteGraph> remote_graph, r_remote_graph, remote_graph_v1, r_remote_graph_v1;
  ARROW_ASSIGN_OR_RAISE(table, CreateArrowInMemoryGraphV2(graph, local_memory_pool.get(), false, true));
  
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

  // V1 initialization
  ARROW_ASSIGN_OR_RAISE(table_v1, CreateArrowInMemoryGraphV1(graph, local_memory_pool.get(), false, true));

  auto col_2_v1 = static_pointer_cast<arrow::ListArray>(table_v1->column(0)->chunk(0));
  auto col_2_v1_inner = static_pointer_cast<arrow::UInt64Array>(col_2_v1->values());
  auto col_2_v1_raw = col_2_v1_inner->raw_values();
  uint64_t size_v1 = align_up(col_2_v1_inner->length()*8, 128)/8;
  cout << "\n\nSize: " << col_2_v1_inner->length() << " -> " << size_v1 << endl;
  uint64_t* column_2_v1;
  ARROW_RETURN_NOT_OK(remote_memory_pool->Allocate(size_v1*8, (uint8_t**)&column_2_v1));
  assert(col_2_v1_inner->length() <= size_v1);
  for (int i = 0; i < col_2_v1_inner->length(); i++) {
    column_2_v1[i] = col_2_v1_raw[i];
  }
  // remote_graph->target = &column_2[0];
  cout << column_2_v1 << "\t [V1] Second column initialized!\n";

  auto col_3_v1 = static_pointer_cast<arrow::ListArray>(table_v1->column(1)->chunk(0));
  auto col_3_v1_inner = static_pointer_cast<arrow::Int64Array>(col_3_v1->values());
  auto col_3_v1_raw = col_3_v1_inner->raw_values();
  size_v1 = align_up(col_3_v1_inner->length()*8, 128)/8;
  cout << "\n\nSize: " << col_3_v1_inner->length() << " -> " << size_v1 << endl;
  int64_t* column_3_v1;
  ARROW_RETURN_NOT_OK(remote_memory_pool->Allocate(size_v1*8, (uint8_t**)&column_3_v1));
  assert(col_3_v1_inner->length() <= size_v1);
  for (int i = 0; i < col_3_v1_inner->length(); i++) {
    column_3_v1[i] = col_3_v1_raw[i];
  } 
  // remote_graph->time = column_3; 
  cout << column_3_v1 << "\t [V1] Third column initialized!\n";

  // RemoteGraph test_remote(nullptr, column_2, &column_3[0]);
#ifdef BM_SG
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


  ARROW_ASSIGN_OR_RAISE(r_table_v1, CreateArrowInMemoryGraphV1(r_graph, local_memory_pool.get(), true, false));
  cout << "\n\nInitializing remote reverse memory\n";

  col_2_v1 = static_pointer_cast<arrow::ListArray>(r_table_v1->column(0)->chunk(0));
  col_2_v1_inner = static_pointer_cast<arrow::UInt64Array>(col_2_v1->values());
  col_2_v1_raw = col_2_v1_inner->raw_values();
  size_v1 = align_up(col_2_v1_inner->length()*8, 128)/8;
  cout << "\n\nSize: " << col_2_v1_inner->length() << " -> " << size_v1 << endl;
  uint64_t* column_21_v1;
  ARROW_RETURN_NOT_OK(remote_memory_pool->Allocate(size_v1*8, (uint8_t**)&column_21_v1));
  assert(col_2_v1_inner->length() <= size_v1);
  for (int i = 0; i < col_2_v1_inner->length(); i++) {
    column_21_v1[i] = col_2_v1_raw[i];
  }
  // remote_graph->target = &column_2[0];
  cout << column_21_v1 << "\t [V1] Second column initialized!\n";

  col_3_v1 = static_pointer_cast<arrow::ListArray>(r_table_v1->column(1)->chunk(0));
  col_3_v1_inner = static_pointer_cast<arrow::Int64Array>(col_3_v1->values());
  col_3_v1_raw = col_3_v1_inner->raw_values();
  size_v1 = align_up(col_3_v1_inner->length()*8, 128)/8;
  cout << "\n\nSize: " << col_3_v1_inner->length() << " -> " << size_v1 << endl;
  int64_t* column_31_v1;
  ARROW_RETURN_NOT_OK(remote_memory_pool->Allocate(size_v1*8, (uint8_t**)&column_31_v1));
  assert(col_3_v1_inner->length() <= size_v1);
  for (int i = 0; i < col_3_v1_inner->length(); i++) {
    column_31_v1[i] = col_3_v1_raw[i];
  } 
  // remote_graph->time = column_3; 
  cout << column_31_v1 << "\t [V1] Third column initialized!\n";


#endif

 /* THIS DOESN'T WORK OUT OF THE BOX. PROBLEM WITH ALLOCATOR!!! 
  std::shared_ptr<arrow::Table> remote_table, remote_r_table;
  ARROW_ASSIGN_OR_RAISE(remote_table, CreateArrowInMemoryGraphV2(graph, remote_memory_pool.get(), false));
  ARROW_ASSIGN_OR_RAISE(remote_r_table, CreateArrowInMemoryGraphV2(r_graph, remote_memory_pool.get(), true));
  */
  // auto remote_graph = make_shared<RemoteGraph>(RemoteGraph(table, false, remote_memory_pool.get()));
  // auto r_remote_graph = make_shared<RemoteGraph>(RemoteGraph(r_table, true, remote_memory_pool.get()));
  
  // ARROW_RETURN_NOT_OK(CreateRemoteGraph(table, remote_graph, remote_memory_pool.get(), false));
  // ARROW_RETURN_NOT_OK(CreateRemoteGraph(r_table, r_remote_graph, remote_memory_pool.get(), true));
  

  // Wait for remote to initialize the remote graph data on the lending cluster
 
  ARROW_RETURN_NOT_OK(waitFor(STATE_REMOTE_INIT_DONE));
  // orc.PrintConfig();
	ARROW_RETURN_NOT_OK(waitFor(STATE_POST_INIT));

   cout << "\nWaiting for remote to initialize the remote graph\n\n";
  ARROW_RETURN_NOT_OK(waitFor(STATE_FILL1_DONE));
  
  cout << "\n Waiting to receive record batch from remote\n\n";
 	ARROW_RETURN_NOT_OK(waitFor(STATE_FILL1_DONEWAIT));


  // Retrieve and recreate remote graph here
	ARROW_RETURN_NOT_OK(waitFor(STATE_FILL3_DONE));

  int threads_counts[7] = {4 , 12, 24, 36, 48, 0, 0};
  int sg_time_windows[5] = {6, 24, 72, 240, -1};
  int ce_time_windows[3] = {24, 72, 240};
  int len_threads = 5;
  int len_tw_sg = 4;
  int len_tw_ce = 3;

  int offset = 2048 * 50000;
  // int offset = 2048 * 1980;


  double sum_times[28][6] = {0};
  double sum_times_2[21][6] = {0};
  int tmp1 = 0, tmp2 = 0;
  // t_start = Clock::now();
  int batch_size = 20480;
  int num_batches = 100; //000;
  // int batch_size_inf = rows.size();
  int batch_size_inf = batch_size*num_batches;
  vector<SCPattern> patterns, patterns_2, patterns_3, patterns_4, patterns_6;
  // int32_t scatter_gather_bins[96][31] = {0};
  vector<vector<int32_t>> sc_bins;
  for (int i = 0; i < 48; i++){
    vector<int32_t> temp(31, 0);
      sc_bins.push_back(temp);
  }
  cout << "Total transactions processed: " << batch_size_inf << " = " << num_batches << " x " << batch_size << endl;
  cout << "\t Index range: " << offset << " -> " << offset + batch_size_inf << endl;

  // omp_set_max_active_levels(2);
  omp_set_dynamic(0);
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
     	auto thread_id = omp_get_thread_num(); 
        int r = i + offset;
        edge e = edge{uniqueId[rows[r].from], uniqueId[rows[r].to], (long)rows[r].timestamp};

        // t_start = Clock::now();
        DetectScatterGather_V2(e, graph, r_graph, patterns_2, sg_time_windows[k]*3600  
          , &sc_bins[thread_id][0]);    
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
        for (int i = 0; i < 48; i++){ // threads
          result_2[j] += sc_bins[i][j];
          sc_bins[i][j] = 0;
        }
        // cout << "bin: " << j << "= " << result_2[j] << endl;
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
  
#ifdef ARROW_INF
  for(auto k = 0; k < len_tw_sg; k++){  // tw
    for(auto j = 0; j < len_threads; j++){  // threads
      omp_set_num_threads(threads_counts[j]);
      t_start_g = Clock::now();
      #pragma omp parallel for private(t_start, t_end, t_delta) shared(sum_times, patterns_2)
      for(int i = 0; i < batch_size_inf; i++){
        auto thread_id = omp_get_thread_num();
        int r = i + offset;
        edge e = edge{uniqueId[rows[r].from], 
          uniqueId[rows[r].to], 
          (long)rows[r].timestamp};

        // t_start = Clock::now();
        DetectScatterGather_V1(table_v1, r_table_v1, e, patterns_4, sg_time_windows[k]*3600
          , &sc_bins[thread_id][0]);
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
        for (int i = 0; i < 48; i++){ // threads
          result_2[j] += sc_bins[i][j];
          sc_bins[i][j] = 0;
        }
        // cout << "bin: " << j << "= " << result_2[j] << endl;
        total_patterns += result_2[j];
      }
      cout <<  "(" << total_patterns << ") #thread = " << threads_counts[j] << ", tw=" << sg_time_windows[k]<< "[h]\t" << t_delta
        << "(s)\t [V1] Local Arrow Scatter-Gather done (inf)\n\n";
      // cout <<  "(" << total_patterns << ") #thread = " << threads_counts[j] << ", tw=" << sg_time_windows[k]<< "[h]\t" << t_delta
      //   << "(s)\t Local Arrow Scatter-Gather done (inf)\n\n";
      patterns_4.clear();
      // memset(scatter_gather_bins, 0, 96*31*sizeof(int));
    }
  }
#endif
  cout << "4.1/6 done\n";
#ifdef ARROW_INF
  for(auto k = 0; k < len_tw_sg; k++){  // tw
    for(auto j = 0; j < len_threads; j++){  // threads
      omp_set_num_threads(threads_counts[j]);
      t_start_g = Clock::now();
      #pragma omp parallel for private(t_start, t_end, t_delta) shared(sum_times, patterns_2)
      for(int i = 0; i < batch_size_inf; i++){
        auto thread_id = omp_get_thread_num();
        int r = i + offset;
        edge e = edge{uniqueId[rows[r].from], 
          uniqueId[rows[r].to], 
          (long)rows[r].timestamp};

        // t_start = Clock::now();   
        DetectScatterGather_V2(table, r_table, e, patterns_4, sg_time_windows[k]*3600
          , &sc_bins[thread_id][0]);    
        t_end = Clock::now();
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
        for (int i = 0; i < 48; i++){ // threads
          result_2[j] += sc_bins[i][j];
          sc_bins[i][j] = 0;
        }
        // cout << "bin: " << j << "= " << result_2[j] << endl;
        total_patterns += result_2[j];
      }
      cout <<  "(" << total_patterns << ") #thread = " << threads_counts[j] << ", tw=" << sg_time_windows[k]<< "[h]\t" << t_delta
        << "(s)\t [V2] Local Arrow Scatter-Gather done (inf)\n\n";
      // cout <<  "(" << total_patterns << ") #thread = " << threads_counts[j] << ", tw=" << sg_time_windows[k]<< "[h]\t" << t_delta
      //   << "(s)\t Local Arrow Scatter-Gather done (inf)\n\n";
      patterns_4.clear();
      // memset(scatter_gather_bins, 0, 96*31*sizeof(int));
    }
  }
#endif
  cout << "4.2/6 done\n";
  // assert(patterns_2.size() == patterns_4.size());
  // assert(patterns_3.size() == patterns_4.size());

  // t_start_g = Clock::now();
  // for(int j = 0; j < num_batches; j++){  
  //   #pragma omp parallel for private(t_start, t_end, t_delta) shared(sum_times, patterns_3)
  //   for(int i = 0; i < batch_size; i++){
  //     edge e = edge{uniqueId[rows[i + j*batch_size].from], 
  //       uniqueId[rows[i + j*batch_size].to], 
  //       (long)rows[i + j*batch_size].timestamp};

  //     t_start = Clock::now();
  //     DetectScatterGather_V2(remote_table, remote_r_table, e, patterns_3, time_window);    
  //     t_end = Clock::now();
  //     t_delta = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
          
  //     // if (temp > 0 ){
  //     //   cout << "#"<< i << " Cycles found for " << e.from << " -> " << e.to;
  //     //   cout << ": " << temp << endl;
  //     // }
  //     // assert(temp == cycles.size());

  //     #pragma omp critical
  //     {
  //       sum_times[2][0] += t_delta;
  //     }

  //     // cout << "Time for arrow V2: " << t_delta << " seconds" << endl;

  //     // cout << "#" << i << "\tArrow V2: "<< patterns_4.size() << endl;
  //     // cout << e.from << "->" << e.to << endl;
  //     // tmp2 = patterns_4.size();
  //     // for (auto t: patterns_4){
  //     //   cout << t.from << " -> " << t.to << " with I = " << t.I << endl;
  //     // }
  //     // patterns_4.clear();
  //   } 
  // }
  // t_end_g = Clock::now();
  // t_delta = std::chrono::duration<double, std::milli>(t_end_g-t_start_g).count() / 1000;
  // cout << t_v2 << "(s)\tRemote Arrow Scatter-Gather done (2048) num_batches = " << num_batches << "\n\n";

  // t_start_g = Clock::now();
  // #pragma omp parallel for private(t_start, t_end, t_delta) shared(sum_times, patterns_3)
  // for(int i = 0; i < batch_size_inf; i++){
  //   edge e = edge{uniqueId[rows[i].from], 
  //     uniqueId[rows[i].to], 
  //     (long)rows[i].timestamp};

  /*   HERE   */
#ifdef ARROW_INF
  for(auto k = 0; k < len_tw_sg; k++){  // tw
    for(auto j = 0; j < len_threads; j++){  // threads
      omp_set_num_threads(threads_counts[j]);
      // if (k == 2 && j <= 2) {
      //   cout << "Skipping tw: " << sg_time_windows[k] << ", #threads: " << threads_counts[j] << endl;
      //   continue;
      // }
      t_start_g = Clock::now();
      #pragma omp parallel for private(t_start, t_end, t_delta) shared(patterns_6)
      for(int i = 0; i < batch_size_inf; i++){
        auto thread_id = omp_get_thread_num();
        int r = i + offset;
        edge e = edge{uniqueId[rows[r].from], 
          uniqueId[rows[r].to], 
          (long)rows[r].timestamp};

        // t_start = Clock::now();
        DetectScatterGather_V1(table_v1, r_table_v1, e, patterns_6, sg_time_windows[k]*3600
        , &sc_bins[thread_id][0], column_2_v1, column_3_v1, column_21_v1, column_31_v1
        );    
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
      sum_times[k*len_threads + j][5] = t_delta;

      int32_t result_2[31] = {0};
      auto total_patterns = 0;
      for (int j = 0; j < 31; j++){  // bins
        for (int i = 0; i < 48; i++){ // threads
          result_2[j] += sc_bins[i][j];
          sc_bins[i][j] = 0;
        }
        // cout << "bin: " << j << "= " << result_2[j] << endl;
        total_patterns += result_2[j];
      }
      cout <<  "(" << total_patterns << ") #thread = " << threads_counts[j] << ", tw=" << sg_time_windows[k]<< "[h]\t" << t_delta
        << "(s)\t [V1] remote arrow scatter-gather done (inf)\n\n";
      // cout <<  "(" << total_patterns << ") #thread = " << threads_counts[j] << ", tw=" << sg_time_windows[k]<< "[h]\t" << t_delta
      //   << "(s)\t remote arrow scatter-gather done (inf)\n\n";
      patterns_6.clear();
      // memset(scatter_gather_bins, 0, 96*31*sizeof(int));
    }
  }
#endif
  cout << "6.1/6 done\n";

#ifdef ARROW_INF
  for(auto k = 0; k < len_tw_sg; k++){  // tw
    for(auto j = 0; j < len_threads; j++){  // threads
      omp_set_num_threads(threads_counts[j]);
      // if (k == 2 && j <= 2) {
      //   cout << "Skipping tw: " << sg_time_windows[k] << ", #threads: " << threads_counts[j] << endl;
      //   continue;
      // }
      t_start_g = Clock::now();
      #pragma omp parallel for private(t_start, t_end, t_delta) shared(patterns_6)
      for(int i = 0; i < batch_size_inf; i++){
        auto thread_id = omp_get_thread_num();
        int r = i + offset;
        edge e = edge{uniqueId[rows[r].from], 
          uniqueId[rows[r].to], 
          (long)rows[r].timestamp};

        // t_start = Clock::now();
        DetectScatterGather_V2(table, r_table, e, patterns_6, sg_time_windows[k]*3600
        , &sc_bins[thread_id][0], false, column_2, column_3, column_21, column_31
        );    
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
      sum_times[k*len_threads + j][5] = t_delta;

      int32_t result_2[31] = {0};
      auto total_patterns = 0;
      for (int j = 0; j < 31; j++){  // bins
        for (int i = 0; i < 48; i++){ // threads
          result_2[j] += sc_bins[i][j];
          sc_bins[i][j] = 0;
        }
        // cout << "bin: " << j << "= " << result_2[j] << endl;
        total_patterns += result_2[j];
      }
      cout <<  "(" << total_patterns << ") #thread = " << threads_counts[j] << ", tw=" << sg_time_windows[k]<< "[h]\t" << t_delta
        << "(s)\t [V2] remote arrow scatter-gather done (inf)\n\n";
      // cout <<  "(" << total_patterns << ") #thread = " << threads_counts[j] << ", tw=" << sg_time_windows[k]<< "[h]\t" << t_delta
      //   << "(s)\t remote arrow scatter-gather done (inf)\n\n";
      patterns_6.clear();
      // memset(scatter_gather_bins, 0, 96*31*sizeof(int));
    }
  }
#endif
  cout << "6.2/6 done\n";

    
  // FloatArrayToCsv((double*)sum_times, 28, 6, "scatter_gather-2M-L-ordered-one_socket.csv");

//   cout << "\tAverage time for naive V2: " << sum_times[0][1]/batch_size_inf << " seconds" << endl;
//   cout << "\tAverage time for LOCAL arrow V2: " << sum_times[1][1]/batch_size_inf << " seconds" << endl;
  // cout << "\tAverage time for REMOTE arrow V2: " << sum_times[2][1]/batch_size_inf << " seconds" << endl;

  #ifndef BM_CE
  cout << "Skipping Cycle Enumeration!\n";
  ARROW_RETURN_NOT_OK(waitFor(STATE_PRE_PROG_END));
  ARROW_RETURN_NOT_OK(waitFor(STATE_PROG_DONE));
  ARROW_RETURN_NOT_OK(orc.ShutdownServer());

  return arrow::Status::OK();
#endif

#endif

#ifdef BM_CE
cout << "*** Starting Cycle enumeration benchmarks ***\n";
  /*
    BENCHMARKS FOR CYCLE ENUMERATION
  */ 
  int total_cycles = 0; // for debugging

  vector<vector<int32_t>> ce_bins;
  for (int i = 0; i < 48; i++){
    vector<int32_t> temp(11, 0);
    ce_bins.push_back(temp);
  }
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
          int temp = FindCycle(graph, 10, path, h, cycles, 0, e.time, ce_time_windows[l] * 3600
          , &ce_bins[t][0]
          );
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

  total_cycles = 0;
  double t1 = 0;
#ifdef NORMAL_INF
  for(auto k = 0; k < len_tw_ce; k++){  // tw
    for(auto j = 0; j < len_threads; j++){  // threads
      omp_set_num_threads(threads_counts[j]);
      t_start_g = Clock::now();
      vector<u_int64_t> path;      
      // unordered_set<u_int64_t> path_set;
      vector<unordered_set<u_int64_t>> h(uniqueId.size(), unordered_set<u_int64_t>());
      // assert(h.size() == uniqueId.size());
      
      vector<vector<u_int64_t>> cycles;
      total_cycles = 0;
      #pragma omp parallel for private(t_start, t_end, t_delta) firstprivate(path, h) shared(sum_times_2, total_cycles, cycles)
      for(int i = 0; i < batch_size_inf; i++){
	auto t = omp_get_thread_num();
        auto r = i + offset;
        edge e = edge{uniqueId[rows[r].from], uniqueId[rows[r].to], (long)rows[r].timestamp};
        path.push_back(e.from);
        path.push_back(e.to);

        // t_start = Clock::now();
        int temp = FindCycle(graph, MAX_DEPTH, path, h, cycles, 0, e.time, ce_time_windows[k] * 3600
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
        // h.clear();
        path.clear();
      } 
      // total_cycles = cycles.size();
      cycles.clear();
      t_end_g = Clock::now();
      t_delta = std::chrono::duration<double, std::milli>(t_end_g-t_start_g).count() / 1000;
      sum_times_2[k*len_threads + j][1] = t_delta;
      
      total_cycles = 0;
      int32_t result_2[31] = {0};
      auto total_patterns = 0;
      for (int j = 0; j < 11; j++){  // bins
        for (int i = 0; i < 48; i++){ // threads
          result_2[j] += ce_bins[i][j];
          ce_bins[i][j] = 0;
        }
        // cout << "bin: " << j << "= " << result_2[j] << endl;
        total_cycles += result_2[j];
      }
      cout << "(" << total_cycles << ") #threads = " << threads_counts[j] << ", tw=" << ce_time_windows[k] << "[h]\t" << t_delta
      << " (s)\t Normal Cycle enumeratin done (inf batch size)\n\n";
    }
  }
  cout << total_cycles << endl;
#endif
  cout << "2/6 done\n";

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
          int temp = FindCycle(table, 10, path, h, cycles, 0, e.time, ce_time_windows[l] * 3600);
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

      int32_t result_2[31] = {0};
      auto total_patterns = 0;
      for (int j = 0; j < 11; j++){  // bins
        for (int i = 0; i < 48; i++){ // threads
          result_2[j] += ce_bins[i][j];
          ce_bins[i][j] = 0;
        }
        // cout << "bin: " << j << "= " << result_2[j] << endl;
        total_cycles += result_2[j];
      }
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
      t_start_g = Clock::now();
      vector<u_int64_t> path;
      vector<unordered_set<u_int64_t>> h(uniqueId.size(), unordered_set<u_int64_t>());
      assert(h.size() == uniqueId.size());
      vector<vector<u_int64_t>> cycles;
      #pragma omp parallel for private(t_start, t_end, t_delta) firstprivate(path, h) shared(sum_times_2, total_cycles, cycles)
      for(int i = 0; i < batch_size_inf; i++){
	auto t = omp_get_thread_num();
        auto r = i + offset;
        edge e = edge{uniqueId[rows[r].from], uniqueId[rows[r].to], (long)rows[r].timestamp};
        path.push_back(e.from);
        path.push_back(e.to);

        // t_start = Clock::now();
        int temp = FindCycle_V1(table_v1.get(), MAX_DEPTH, path, h, cycles, 0, e.time, ce_time_windows[k] * 3600          
	    , &ce_bins[t][0]
        );
        // t_end = Clock::now();
        // t_delta = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;

        // #pragma omp critical
        // {
        //   // sum_times_2[k*len_threads + j][3] += t_delta;
        //   total_cycles += temp;
        // }
        // h.clear();
        path.clear();
      } 
      // total_cycles = cycles.size();
      cycles.clear();
      t_end_g = Clock::now();
      t_delta = std::chrono::duration<double, std::milli>(t_end_g-t_start_g).count() / 1000;
      sum_times_2[k*len_threads + j][3] = t_delta;
      
      total_cycles = 0;
      int32_t result_2[31] = {0};
      auto total_patterns = 0;
      for (int j = 0; j < 11; j++){  // bins
        for (int i = 0; i < 48; i++){ // threads
          result_2[j] += ce_bins[i][j];
          ce_bins[i][j] = 0;
        }
        // cout << "bin: " << j << "= " << result_2[j] << endl;
        total_cycles += result_2[j];
      }

      cout << "(" << total_cycles << ") #threads = " << threads_counts[j] << ", tw=" << ce_time_windows[k] << "[h]\t" << t_delta
        << " (s)\t [V1] Local Arrow Cycle enumeration done (inf)\n\n";
      // cout << "(" << total_cycles << ") #threads = " << threads_counts[j] << ", tw=" << ce_time_windows[k] << "[h]\t" << t_delta
      //   << " (s)\t Local Arrow Cycle enumeration done (inf)\n\n";
    }
  }
  cout << total_cycles << endl;
#endif
  cout << "4.1/6 done\n";

#ifdef ARROW_INF
  for(auto k = 0; k < len_tw_ce; k++){  // tw
    for(auto j = 0; j < len_threads; j++){  // threads
      omp_set_num_threads(threads_counts[j]);
      t_start_g = Clock::now();
      vector<u_int64_t> path;
      vector<unordered_set<u_int64_t>> h(uniqueId.size(), unordered_set<u_int64_t>());
      assert(h.size() == uniqueId.size());
      vector<vector<u_int64_t>> cycles;
      #pragma omp parallel for private(t_start, t_end, t_delta) firstprivate(path, h) shared(sum_times_2, total_cycles, cycles)
      for(int i = 0; i < batch_size_inf; i++){
	auto t = omp_get_thread_num();
        auto r = i + offset;
        edge e = edge{uniqueId[rows[r].from], uniqueId[rows[r].to], (long)rows[r].timestamp};
        path.push_back(e.from);
        path.push_back(e.to);

        // t_start = Clock::now();
        int temp = FindCycle_V2(table.get(), MAX_DEPTH, path, h, cycles, 0, e.time, ce_time_windows[k] * 3600          
	    , &ce_bins[t][0]
        );
        // t_end = Clock::now();
        // t_delta = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;

        // #pragma omp critical
        // {
        //   // sum_times_2[k*len_threads + j][3] += t_delta;
        //   total_cycles += temp;
        // }
        // h.clear();
        path.clear();
      } 
      // total_cycles = cycles.size();
      cycles.clear();
      t_end_g = Clock::now();
      t_delta = std::chrono::duration<double, std::milli>(t_end_g-t_start_g).count() / 1000;
      sum_times_2[k*len_threads + j][3] = t_delta;
      
      total_cycles = 0;
      int32_t result_2[31] = {0};
      auto total_patterns = 0;
      for (int j = 0; j < 11; j++){  // bins
        for (int i = 0; i < 48; i++){ // threads
          result_2[j] += ce_bins[i][j];
          ce_bins[i][j] = 0;
        }
        // cout << "bin: " << j << "= " << result_2[j] << endl;
        total_cycles += result_2[j];
      }

      cout << "(" << total_cycles << ") #threads = " << threads_counts[j] << ", tw=" << ce_time_windows[k] << "[h]\t" << t_delta
        << " (s)\t [V2] Local Arrow Cycle enumeration done (inf)\n\n";
      // cout << "(" << total_cycles << ") #threads = " << threads_counts[j] << ", tw=" << ce_time_windows[k] << "[h]\t" << t_delta
      //   << " (s)\t Local Arrow Cycle enumeration done (inf)\n\n";
    }
  }
  cout << total_cycles << endl;
#endif
  cout << "4.2/6 done\n";

#ifdef ARROW_INF
  for(auto k = 0; k < len_tw_ce; k++){  // tw
    for(auto j = 0; j < len_threads; j++){  // threads
      // if (k == 0 && j == 0) {
      //   cout << "Skipping tw: " << ce_time_windows[k] << ", #threads: " << threads_counts[j] << endl;
      //   continue;
      // }
      omp_set_num_threads(threads_counts[j]);
      t_start_g = Clock::now();
      vector<u_int64_t> path;
      vector<unordered_set<u_int64_t>> h(uniqueId.size(), unordered_set<u_int64_t>());
      assert(h.size() == uniqueId.size());
      vector<vector<u_int64_t>> cycles;
      #pragma omp parallel for private(t_start, t_end, t_delta) firstprivate(path, h) shared(sum_times_2, total_cycles, cycles)
      for(int i = 0; i < batch_size_inf; i++){
	auto t = omp_get_thread_num();
        auto r = i + offset;
        edge e = edge{uniqueId[rows[r].from], uniqueId[rows[r].to], (long)rows[r].timestamp};
        path.push_back(e.from);
        path.push_back(e.to);

        // t_start = Clock::now();
        int temp = FindCycle_V1(table_v1.get(), MAX_DEPTH, path, h, cycles, 0, e.time, ce_time_windows[k] * 3600
        , &ce_bins[t][0] , column_2_v1, column_3_v1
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
      } 
      total_cycles = cycles.size();
      cycles.clear();
      t_end_g = Clock::now();
      t_delta = std::chrono::duration<double, std::milli>(t_end_g-t_start_g).count() / 1000;
      sum_times_2[k*len_threads + j][5] = t_delta;
      
      total_cycles = 0;
      int32_t result_2[31] = {0};
      auto total_patterns = 0;
      for (int j = 0; j < 11; j++){  // bins
        for (int i = 0; i < 48; i++){ // threads
          result_2[j] += ce_bins[i][j];
          ce_bins[i][j] = 0;
        }
        // cout << "bin: " << j << "= " << result_2[j] << endl;
        total_cycles += result_2[j];
      }

      cout << "(" << total_cycles << ") #threads = " << threads_counts[j] << ", tw=" << ce_time_windows[k] << "[h]\t" << t_delta
        << " (s)\t [V1] Remote Arrow Cycle enumeration done (inf)\n\n";
      // cout << "(" << total_cycles << ") #threads = " << threads_counts[j] << ", tw=" << ce_time_windows[k] << "[h]\t" << t_delta
      //   << " (s)\t Remote Arrow Cycle enumeration done (inf)\n\n";
    }
  }
  cout << total_cycles << endl;
#endif
  cout << "6.1/6 done\n";


#ifdef ARROW_INF
  for(auto k = 0; k < len_tw_ce; k++){  // tw
    for(auto j = 0; j < len_threads; j++){  // threads
      // if (k == 0 && j == 0) {
      //   cout << "Skipping tw: " << ce_time_windows[k] << ", #threads: " << threads_counts[j] << endl;
      //   continue;
      // }
      omp_set_num_threads(threads_counts[j]);
      t_start_g = Clock::now();
      vector<u_int64_t> path;
      vector<unordered_set<u_int64_t>> h(uniqueId.size(), unordered_set<u_int64_t>());
      assert(h.size() == uniqueId.size());
      vector<vector<u_int64_t>> cycles;
      #pragma omp parallel for private(t_start, t_end, t_delta) firstprivate(path, h) shared(sum_times_2, total_cycles, cycles)
      for(int i = 0; i < batch_size_inf; i++){
	auto t = omp_get_thread_num();
        auto r = i + offset;
        edge e = edge{uniqueId[rows[r].from], uniqueId[rows[r].to], (long)rows[r].timestamp};
        path.push_back(e.from);
        path.push_back(e.to);

        // t_start = Clock::now();
        int temp = FindCycle_V2(table.get(), MAX_DEPTH, path, h, cycles, 0, e.time, ce_time_windows[k] * 3600
        , &ce_bins[t][0] , column_2, column_3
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
      } 
      total_cycles = cycles.size();
      cycles.clear();
      t_end_g = Clock::now();
      t_delta = std::chrono::duration<double, std::milli>(t_end_g-t_start_g).count() / 1000;
      sum_times_2[k*len_threads + j][5] = t_delta;
      
      total_cycles = 0;
      int32_t result_2[31] = {0};
      auto total_patterns = 0;
      for (int j = 0; j < 11; j++){  // bins
        for (int i = 0; i < 48; i++){ // threads
          result_2[j] += ce_bins[i][j];
          ce_bins[i][j] = 0;
        }
        // cout << "bin: " << j << "= " << result_2[j] << endl;
        total_cycles += result_2[j];
      }

      cout << "(" << total_cycles << ") #threads = " << threads_counts[j] << ", tw=" << ce_time_windows[k] << "[h]\t" << t_delta
        << " (s)\t [V2] Remote Arrow Cycle enumeration done (inf)\n\n";
      // cout << "(" << total_cycles << ") #threads = " << threads_counts[j] << ", tw=" << ce_time_windows[k] << "[h]\t" << t_delta
      //   << " (s)\t Remote Arrow Cycle enumeration done (inf)\n\n";
    }
  }
  cout << total_cycles << endl;
#endif
  cout << "6.2/6 done\n";



  // FloatArrayToCsv((double*)sum_times_2, 21, 6, "cycle_enum-2M-L-ordred-one_socket.csv");
  cout << total_cycles<< "\tAverage time for naive V2 cycle enum: " << t1/batch_size_inf << " seconds" << endl;
  cout << "\tAverage time for LOCAL arrow V2 cycle enum: " << t2/batch_size_inf << " seconds" << endl;
  // cout << "\tAverage time for REMOTE arrow V2: " << sum_times[5][1]/batch_size_inf << " seconds" << endl;

  #endif

  ARROW_RETURN_NOT_OK(waitFor(STATE_PRE_PROG_END));
  ARROW_RETURN_NOT_OK(waitFor(STATE_PROG_DONE));
  ARROW_RETURN_NOT_OK(orc.ShutdownServer());

  return arrow::Status::OK();

}

int main() {
  // arrow::Status st = RunBenchmarks();
  // arrow::Status st = TestCycleEnum();
  // arrow::Status st = TestTableV2();
  // arrow::Status st = TestGraphManager();
  // arrow::Status st = TestGraphManagerLocal();
  // arrow::Status st = TestGraphManagerCELocal();
  arrow::Status st = TestGraphManagerGrpc();

  if (!st.ok()) {
    std::cerr << st << std::endl;
    std::cout << "Exiting suddently!\n";
    return 1;
  }
  std::cout << "Exiting gracefully!\n";
  return 0;
}

