# Structural scaffolding
Today: Implement classes and structure of application into Arrow.

## Who sends flush commands?
Who sends the flushing commands? When server A writes to regions of server B there are two possibilities:
1) A write, sends flush command to all nodes, then releases lock on region B
2) A write, sends unlock to B, B sends flush to all nodes

I think 1 is better as it guarantees no race conditions. In 2 for example: A writes, B unlocks, other B thread then can immediately give away lock before flush commands are sent.

## Who collects Array chunks?
1) Every node's segments are sent to every other node. Every node keeps list of nodes received.
2) One "master" node collects all segments. These collected segments are then sent in one package to all other nodes. Every node then has to create a ChunkedArray.

1 has the con that every chunk has to be sent to every other node --> inefficient

2 has con of making system complicated. More states in which the system can be.

2 needs a system in which master nodes are defined, needs a system in which an extra state for nodes need to be there for them to be done writing, waiting for the master node to assemble everything. The master node in the end will advance every other node.

2 has pro that all nodes can flush at once.

## Data format collected arrays
Order at which arrays come in is not ordered. How do we order them?

Add all incoming arrays to a list. Keep track of metadata of chunk, i.e. start_index, length. In next step we will insert them into ChunkedArray, ordered by start_index.

## Array ordering?
Do we need to keep tyhe order of data in an array?

- For genomics application we need an ordered set. For analytics we do not need ordering when there is a timestamp available.
  - In general ordered set is better for indexing and performance

--> Keep order of dataset

Arrow ChunkedArray is initialized using:
```c++
// Then, we use that to initialize a ChunkedArray, which can be used with other
// functions in Arrow! This is good, since having a normal vector of arrays wouldn't
// get us far.
arrow::ArrayVector month_vecs{months, months2};
std::shared_ptr<arrow::ChunkedArray> month_chunks =
    std::make_shared<arrow::ChunkedArray>(month_vecs);
```

type_fwd.h defines ArrayVector as 
```c++
using ArrayVector = std::vector<std::shared_ptr<Array>>;
```

Seems like ArrayVector is just wrapper for Array. Thus we can use cpp vector methods to dynamically build up array??

## IPC does not support Array sending??
FALSE! See next log 16/3/23

IPC only seems to support sending RecordBatches. 

Arrow Flight uses this as follows:
- Remote data is put in RecordBatch
- RecordBatches are sent in chunks
- Local data is assembled from RecordBatch chunks into Table.

--> Gives rise to requirement of data to be sent put into RecordBatch. Possibly in a single column RecordBatch.

RecordBatch has sense of order? No. Internally in RecordBatch there is, slices of RecordBatch have to.

The tests of Arrow Flight stream vector of RecordBatch

--> Actually better to send over RecordBatch. This gives rise to applications making not only a big array, but also a big shared Table!

### Researching RecordBatch format
For RecordBatch class holds:
> An abstract interface for a given type of device reveals some, but not all, properties of the actual device: it describes the common aspects of devices of that type, omitting the aspects that distinguish them from each other.

Then we have:
```c++
// \class SimpleRecordBatch
/// \brief A basic, non-lazy in-memory record batch
class SimpleRecordBatch : public RecordBatch {
  ...

 private:
  std::vector<std::shared_ptr<ArrayData>> columns_;
};
```

Creating RecordBatch is NOT zero-copy. As RecordBatch goes from c++ array to an Arrow format, there needs to be some copying/serialization.

### Arrow Flight creates misaligned buffers
Open issue:
<https://github.com/apache/arrow/issues/32276>

