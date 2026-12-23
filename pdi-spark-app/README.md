# Spark Application
This project consists of components specific to running transformations on Spark with AEL.

## Sub Projects
* ```pdi-spark-driver```
  * The main Spark application that is kicked off by the Daemon.  It starts the Spark session, connects back to the
  Daemon, and loads the Spark engine through the Kettle plugin registry (```SystemManager```, no OSGi).
* ```pdi-spark-engine-operations```
  * Where the magic happens; converts Kettle steps into Spark native operations.  Logic to run transformations happens
  here.

## Build Instructions
For build instructions plese refer to the repository parent 
[README.md](../README.md)

