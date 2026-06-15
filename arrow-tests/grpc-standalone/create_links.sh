#!/bin/bash

mkdir -p lib
cd lib
echo "Linking built arrow"
ln -s ../../../arrow/cpp/build-debug/debug/ debug
ln -s ../../../arrow/cpp/build-release/release/ release
echo "Done linking arroq"

cd ..
mkdir -p "include"
cd include
echo "Linking absl"
ln -s ../../../arrow/cpp/build-debug/absl_ep-install/include absl
echo "Linking arrow_generated"
ln -s ../../../arrow/cpp/build-debug/src arrow_generated
echo "Linking gRPC"
ln -s ../../../arrow/cpp/build-debug/grpc_ep-install/include grpc
echo "Linking protobug"
ln -s ../../../arrow/cpp/build-debug/protobuf_ep-install/include/ protobuf

echo "Linking arrow src"
mkdir -p "arrow"
cd arrow
ln -s ../../../../arrow/cpp/src/arrow/ arrow

echo "Returning to start directory"
cd ../../

echo "Done Linking! (Without double checks)"
