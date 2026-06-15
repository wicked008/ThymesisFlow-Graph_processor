# Memory sharing with Apache Arrow and ThymesisFlow

## TODO
[ ] Example serialization
[ ] Example local and remote memory pool
[ ] Example huge table
[ ] Benchmark explanations
[ ] Comment tf_orchestrate.cc
  
## Modifications to Arrow
- Add CmakeOption for ThymesisFlow. Specifically enable gRPC and Protobuf dependency to ThymesisFlow flag
- Compile tf_orchestrate.proto Protobuf file on build
- Files added to Arrow build system: tf_orchestrate.[cc|h], tf_serializer.[cc|h], tmalloc.[cc|h]

## Modifications Fletcher serializer
- Added a ToProto method which serializes the serialized Fletcher structure into a Protobuf structure

## Arrow ThymesisFlow
General structure of orchestrator

