#include <arrow/api.h>
#include <arrow/io/api.h>
#include <arrow/result.h>
#include <arrow/status.h>
#include <arrow/compute/api.h>

#include <iostream>
#include <vector>

#include <chrono>

#include "GraphManager.h"
#include "graph_helper.h"
#include "graph_helper_arrow.h"

#include "common.h"

#include "tests_p9.h"

using Clock = std::chrono::high_resolution_clock;
using TimePoint = std::chrono::time_point<Clock>;


arrow::Status TestGraphManagerGrpc(int argc, char** argv) {
	perf("");
	arrow::Orchestrator orc;

	// Not able to write to remote memory
	if(GRPC_LOCAL){
		// For fp03 only run
		ARROW_RETURN_NOT_OK(orc.AddDeviceLocal(
			0, false, "127.0.0.1:6000", 
			(void*)0x900000000000, 31UL*1024*1024*1024));
	} else {
		ARROW_RETURN_NOT_OK(orc.AddDeviceLocal(
			0, false, "172.20.32.87:6000", 
			(void*)0x900000000000, 31UL*1024*1024*1024));
	}
	ARROW_RETURN_NOT_OK(orc.MapDevice(0));
	
	if(GRPC_USE_RAM){
		ARROW_RETURN_NOT_OK(orc.AddDeviceLocal(
			1, true, "0.0.0.0:6001", 
			(void*)0xB00000000000, 31UL*1024*1024*1024));
	} else {
		ARROW_RETURN_NOT_OK(orc.AddDeviceFile(
			1, true, "0.0.0.0:6001", 
			(void*)0xB00000000000, 31UL*1024*1024*1024, std::string("/dev/mishmem-s1")));
	}
	ARROW_RETURN_NOT_OK(orc.MapDevice(1));

	ARROW_RETURN_NOT_OK(orc.InitializeServer());
	orc.WaitAllDevicesOnline();
	perf("WaitAllDevicesOnline");
	orc.PrintConfig();

    ARROW_ASSIGN_OR_RAISE(shared_ptr<arrow::tf_device> dev_remote, orc.GetDevice(1));
    std::shared_ptr<arrow::MemoryPool> local_memory_pool = dev_remote->memory_pool;
	
	
	// TimePoint t_start, t_end;
    // double t_test;
    // // Data is read locally
    // vector<string> columns;
    // vector<row> rows;
    // unordered_map<u_int64_t, u_int64_t> unique_ids;
    // std::cout << "Started reading data!\n";

    // // string file_name = "../LI-Small-ordered.csv";
    // // string file_name = "../HI-Small-Full-ordered.csv";
    // string file_name = "../HI-Medium-Full-ordered.csv";
    // // string file_name = "../LI-Large-ordered.csv";
    // readCSV(file_name, true, columns, rows);
    // std::cout << "Finished reading data! " << file_name << "\n";
    // u_int64_t num_accounts = CreateUniqueId(rows, unique_ids, false);

	
	ARROW_RETURN_NOT_OK(waitFor(STATE_LOCAL_INIT_DONE));

	
    // vector<unordered_map<u_int64_t, vector<long> >> graph(num_accounts);
    // t_start = Clock::now();
    // CreateInMemoryGraph(rows, unique_ids, graph);
    // t_end = Clock::now();
    // t_test = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
    // std::cout << "Creating native graph: " << t_test << " [s]\n";

    // vector<unordered_map<u_int64_t, vector<long> >> r_graph(num_accounts);
    // t_start = Clock::now();
    // CreateReverseInMemoryGraph(rows, unique_ids, r_graph);
    // t_end = Clock::now();
    // t_test = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
    // std::cout << "Creating REVERSE native graph: " << t_test << " [s]\n";

    // std::shared_ptr<arrow::Table> table, r_table;
    // t_start = Clock::now();
    // ARROW_ASSIGN_OR_RAISE(table, CreateArrowInMemoryGraphV2(graph, local_memory_pool.get(), false, false));
    // t_end = Clock::now();
    // t_test = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
    // std::cout << "Creating arrow graph: " << t_test << " [s]\n";
    
    // t_start = Clock::now();
    // ARROW_ASSIGN_OR_RAISE(r_table, CreateArrowInMemoryGraphV2(r_graph, local_memory_pool.get(), true, false));
    // t_end = Clock::now();
    // t_test = std::chrono::duration<double, std::milli>(t_end-t_start).count() / 1000;
    // std::cout << "Creating arrow REVERSE graph: " << t_test << " [s]\n";

	// GraphManager manager = GraphManager(unique_ids, local_memory_pool);
	// int batch_size = BATCH_SIZE;
	// // Create a graph manager here and load all data into it
	// int temp1=0, temp2=0;
    // int i = 0;
    // while(true)
    // {
    //     temp2 = std::min(batch_size, (int)rows.size()-temp1);
    //     manager.AddTransactionBatch(rows, temp2, temp1);
    //     if(i++ % 1000 == 0)
    //         cout << "Added batch #" << i << " to the GraphManager in " << " s\n";
    //     temp1 += batch_size;
    //     if (temp1 >= rows.size()){
    //         cout << "#transactions added: " << temp1 << " - last batch size: " << temp2 << endl;
    //         break;
    //     }    
    // }
	// // Extract the tables' information
	// manager.CreateSharedArrowData(false);
	// manager.CreateSharedArrowData(true);
	// manager.InitializeCacheServer("0.0.0.0:6002", true);
	// // Ready the new gRPC service (use same listening port?)
	
	ARROW_RETURN_NOT_OK(waitFor(STATE_REMOTE_INIT_DONE));

	
	ARROW_RETURN_NOT_OK(waitFor(STATE_POST_INIT));

	
	// std::cout << "Done re-creating tables on remote\n\n";
	ARROW_RETURN_NOT_OK(waitFor(STATE_FILL1_DONE));
	
 	ARROW_RETURN_NOT_OK(waitFor(STATE_FILL1_DONEWAIT));

	ARROW_RETURN_NOT_OK(waitFor(STATE_FILL3_DONE));

	ARROW_RETURN_NOT_OK(waitFor(STATE_PRE_PROG_END));
    ARROW_RETURN_NOT_OK(waitFor(STATE_PROG_DONE));

    ARROW_RETURN_NOT_OK(orc.ShutdownServer());
	// ARROW_RETURN_NOT_OK(manager.ShutdownServer());

    return arrow::Status::OK();
}


arrow::Status RunMain(int argc, char** argv) {
	perf("");
	arrow::Orchestrator orc;

	// Not able to write to remote memory
	ARROW_RETURN_NOT_OK(orc.AddDeviceLocal(
		0, false, "172.20.32.87:6000", 
		(void*)0x900000000000, 31UL*1024*1024*1024));
	ARROW_RETURN_NOT_OK(orc.MapDevice(0));

	ARROW_RETURN_NOT_OK(orc.AddDeviceFile(
		1, true, "0.0.0.0:6001", 
		(void*)0xB00000000000, 31UL*1024*1024*1024, std::string("/dev/mishmem-s1")));
	ARROW_RETURN_NOT_OK(orc.MapDevice(1));

	ARROW_RETURN_NOT_OK(orc.InitializeServer());
	orc.WaitAllDevicesOnline();
	perf("WaitAllDevicesOnline");

	orc.PrintConfig();
	ARROW_RETURN_NOT_OK(waitFor(STATE_LOCAL_INIT_DONE));

	ARROW_RETURN_NOT_OK(waitFor(STATE_REMOTE_INIT_DONE));

	
	ARROW_RETURN_NOT_OK(waitFor(STATE_POST_INIT));

	
	// ****** Load data and create remote graphs here *****
	// std::vector<string> columns;
	// std::vector<row> rows;
	// std::unordered_map<u_int64_t, u_int64_t> uniqueId;
	// std::cout << "Started reading data!\n";

	// std::string file_name = "/tmp/LI-Small.csv";
	// readCSV(file_name, true, columns, rows);
	// cout << "Finished reading data!\n";
	// u_int64_t num_accounts = CreateUniqueId(rows, uniqueId, false);
	// std::vector<std::unordered_map<u_int64_t, std::vector<long> >> graph(num_accounts);
	// CreateInMemoryGraph(rows, uniqueId, graph);

	// std::vector<std::unordered_map<u_int64_t, std::vector<long> >> r_graph(num_accounts);
	// CreateReverseInMemoryGraph(rows, uniqueId, r_graph);
	
	// arrow::MemoryPool * local_memory_pool;
	// ARROW_RETURN_NOT_OK(arrow::thymesismalloc_memory_pool(&local_memory_pool));
	  
	// std::shared_ptr<arrow::Table> table, r_table;
  	// ARROW_ASSIGN_OR_RAISE(table, CreateArrowInMemoryGraphV2(graph, local_memory_pool, false, true));
	// ARROW_ASSIGN_OR_RAISE(r_table, CreateArrowInMemoryGraphV2(r_graph, local_memory_pool, true, false));
	
	// std::cout << "Done re-creating tables on remote\n\n";
	ARROW_RETURN_NOT_OK(waitFor(STATE_FILL1_DONE));
	/*		*	*	*	*	*	*	*	*	*	*	*	*/
	
	// /* 	Creating remote graph and sending it to compute node*/
	// auto col_2 = static_pointer_cast<arrow::ListArray>(table->column(1)->chunk(0));
	// auto col_2_inner = static_pointer_cast<arrow::UInt64Array>(col_2->values());
	// auto col_2_raw = col_2_inner->raw_values();
	// // uint64_t size = align_up(col_2_inner->length()*8, 128)/8;
	// // cout << "\n\nSize: " << col_2_inner->length() << " -> " << size << endl;
	// arrow::UInt64Builder uint64builder(local_memory_pool);
	// ARROW_RETURN_NOT_OK(uint64builder.AppendValues(col_2_raw, col_2_inner->length()));
	// ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> targets, uint64builder.Finish());
	// cout << "\t Second column initialized!\n";	


	// auto col_3 = static_pointer_cast<arrow::ListArray>(table->column(2)->chunk(0));
	// auto col_3_inner_1 = static_pointer_cast<arrow::ListArray>(col_3->values());
	// auto col_3_inner_2 = static_pointer_cast<arrow::Int64Array>(col_3_inner_1->values());
	// auto col_3_raw = col_3_inner_2->raw_values();
	// // size = align_up(col_3_inner_2->length()*8, 128)/8;
	// // cout << "\n\nSize: " << col_3_inner_2->length() << " -> " << size << endl;
	// arrow::Int64Builder int64builder(local_memory_pool);
	// ARROW_RETURN_NOT_OK(int64builder.AppendValues(col_3_raw, col_3_inner_2->length()));
	// ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Array> times, int64builder.Finish());
	// cout << "\t Third column initialized!\n";	

	// assert(col_2_inner->length() == col_3_inner_2->length());
	
	// ARROW_RETURN_NOT_OK(targets->Validate());
	// ARROW_RETURN_NOT_OK(times->Validate());

	// std::shared_ptr<arrow::Schema> schema;
	// std::shared_ptr<arrow::Field> target, time;
	// target = arrow::field("target", arrow::uint64());
	// time = arrow::field("time", arrow::int64());
	// schema = arrow::schema({target, time});
	// std::shared_ptr<arrow::RecordBatch> rbatch = arrow::RecordBatch::Make(schema, col_2_inner->length(), {targets, times});
	
	// cout << "\nSuccessfully created a record batch!\n\n";
	// Send record batch before this wait
 	ARROW_RETURN_NOT_OK(waitFor(STATE_FILL1_DONEWAIT));
	/*		*	*	*	*	*	*	*	*	*	*	*	*/

	// Waiting for compute to read and parse the sent record batch
	ARROW_RETURN_NOT_OK(waitFor(STATE_FILL3_DONE));

	ARROW_RETURN_NOT_OK(waitFor(STATE_PRE_PROG_END));
    ARROW_RETURN_NOT_OK(waitFor(STATE_PROG_DONE));

    ARROW_RETURN_NOT_OK(orc.ShutdownServer());

    return arrow::Status::OK();
	/*		END OF PROGRAM HERE!!!!		*/

	/*
	const uint64_t SIZE = 150*1024*1024;

	// Make a test recordbatch
	arrow::MemoryPool * local_memory_pool;
	ARROW_RETURN_NOT_OK(arrow::thymesismalloc_memory_pool(&local_memory_pool));
	ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::RecordBatch> local_record_batch, generateTestRecordBatch(local_memory_pool, SIZE));
	ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Table> local_table, arrow::Table::FromRecordBatches({local_record_batch}));


	ARROW_RETURN_NOT_OK(waitFor(STATE_POST_INIT));

	// client0 is running ping pong test

	ARROW_RETURN_NOT_OK(waitFor(STATE_FILL1_DONE));

	// client 0 is running microbenchmarks

	ARROW_RETURN_NOT_OK(waitFor(STATE_FILL1_DONEWAIT));

	const int STEPS = 20;
	const int ITER_COUNT = 5; // How often to repeat measurements
	const int SLICE_SIZE = SIZE / STEPS;
	double md_measure[STEPS][3]; // i, rows, time
	double raw_measure[ITER_COUNT];

  TimePoint t_start, t_end;

	// unsigned long int sent_rows = 0;
	// for (int i = 0; i < STEPS; i++) {
	// 	for (int j = 0; j < ITER_COUNT; j++) {
	// 		std::shared_ptr<arrow::RecordBatch> rbatch_slice = local_record_batch->Slice(0, (i+1)*SLICE_SIZE);
			
	// 		t_start = Clock::now();
	// 		ARROW_RETURN_NOT_OK(orc.SendRecordBatchMD(rbatch_slice, sent_rows));
	// 		t_end = Clock::now();
	// 		sent_rows += (i+1)*SLICE_SIZE;

	// 		double ms_double = std::chrono::duration<double, std::milli>(t_end - t_start).count();
	// 		raw_measure[j] = ms_double;
	// 	}

	// 	md_measure[i][0] = i;
	// 	md_measure[i][1] = (i+1)*SLICE_SIZE;
	// 	md_measure[i][2] = CalcArrayAvg(raw_measure, ITER_COUNT);
	// }
	// FloatArrayToCsv((double *)(&md_measure), STEPS, 3, "./bm_transfer_metadata.csv");

	// usleep(1 * 1000*1000); 

	ARROW_RETURN_NOT_OK(waitFor(STATE_FILL2_DONE));

	// ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::tf_device> dev, orc.GetDevice(0));
	// sent_rows = 0;
	// for (int i = 0; i < STEPS; i++) {
	// 	for (int j = 0; j < ITER_COUNT; j++) {
	// 		std::shared_ptr<arrow::Table> table_slice = local_table->Slice(0, (i+1)*SLICE_SIZE);
	// 		t_start = Clock::now();
	// 		ARROW_RETURN_NOT_OK(orc.SendTableFull(table_slice, sent_rows));
	// 		t_end = Clock::now();
	// 		sent_rows += (i+1)*SLICE_SIZE;

	// 		double ms_double = std::chrono::duration<double, std::milli>(t_end - t_start).count();
	// 		raw_measure[j] = ms_double;

	// 		ARROW_RETURN_NOT_OK(dev->client->ClearChunks());
	// 	}
	// 	md_measure[i][0] = i;
	// 	md_measure[i][1] = (i+1)*SLICE_SIZE;
	// 	md_measure[i][2] = CalcArrayAvg(raw_measure, ITER_COUNT);
	// }
	// FloatArrayToCsv((double *)(&md_measure), STEPS, 3, "./bm_transfer_full.csv");

	usleep(1 * 1000*1000); 

	ARROW_RETURN_NOT_OK(waitFor(STATE_FILL2_DONEWAIT));

	// client0 running access pattern benchmarks

	ARROW_RETURN_NOT_OK(waitFor(STATE_FILL3_DONE));

	ARROW_RETURN_NOT_OK(waitFor(STATE_PRE_PROG_END));

	ARROW_RETURN_NOT_OK(waitFor(STATE_PROG_DONE));
	
	ARROW_RETURN_NOT_OK(orc.ShutdownServer());
	return arrow::Status::OK();
	*/
}

int main(int argc, char** argv) {
	// arrow::Status status = RunMain(argc, argv);
	arrow::Status status = TestGraphManagerGrpc(argc, argv);
	if (!status.ok()) {
		std::cerr << status.ToString() << std::endl;
		return EXIT_FAILURE;
	}
	printf("Gracefull success exit\n");
	return EXIT_SUCCESS;
}
