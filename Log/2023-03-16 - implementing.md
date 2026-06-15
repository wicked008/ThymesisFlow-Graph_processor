# Implementing orchestrator

## gRPC threading model
<https://groups.google.com/g/grpc-io/c/Cul6fd7cOB0>

> The C++ server has two threading models available: sync and async. Most users will want to use the sync model: the server will have an (internal) threadpool that manages multiplexing requests onto some number of threads (reusing threads between requests). The async model allows you to bring your own threading model, but is a little trickier to use - in that mode you request new calls when your server is ready for them, and block in completion queues while there is no work to do. By arranging when you block on the completion queues, and on which completion queues you make requests, you can arrange a wide variety of threading models.

## How to get bytes ipc
C/Glib: <https://stackoverflow.com/questions/72871476/how-to-stream-apache-arrow-recordbatches-in-c>

Someone using unix socket to send C++ ipc to Python: <https://gist.github.com/westonpace/f5657117d7121b84c1356adec350fdb2>

The flow would be something like:
- Server creates a StreamWriter with the given table. The MakeStreamWriter returns a RecordBatchWriter which has the WriteTable method. We chain the output stream of the RecordBatchWriter to an RPC streaming service
- Client also creates a receive RecordBatchStreamReader. This is chained with the RPC service server which creates a table.
- Received client table is added to the "Table List" of the client
- In the end the table list is concatenated into the main Table spanning all nodes

## IPc ondersteund wel Tables!!
RecordBatchWriter heeft gewoon een functie WriteTable: Write possibly-chunked table by creating sequence of record batches. In die gist hierboven wordt dat gebruikt.

## Threading
A node will need to be able to receive chunks while it is doing it's own sending.  gRPC already has the threadpools

## Meeting::
Apache Iceberg

Difference is the location of compute. Iceberg is layer higher than arrow, where Iceberg partitions data across nodes, dividing compute between them.