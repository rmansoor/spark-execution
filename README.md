# Spark Execution
This project consists of different components that make up the Spark Execution .  It introduces the
ability to support multiple transformation engines.  Engines are based on different technologies such as Kettle, Spark,
Mesos, Flink, etc.  This is important as it gives the user the ability to write a transformation that can be run in
different runtime environments.

## Architecture
The following is an overall architecture diagram for how it communicates.  In this example we use Spark engine; but
other engine can be used in the future.

![AEL Sequence Diagram](doc/ael-sequence.png?raw=true "AEL Sequence Diagram")

Top Level Components:
* PDI Client - Spoon or Pentaho Server
* Daemon - Server application installed on a node in cluster
* Spark Application - Application submitted to the Spark framework that will run the native transformation

The client is a Spoon client or Pentaho Server that will kick off a transformation.  The transformation is submitted to
the Daemon by means of an ```ExecutionManger```.  The ```ExecutionManager``` will convert the Kettle transformation into
a Spark native transformation (when possible) and create an ```Execution```.  The ```Execution``` is available on the
network awaiting for a Spark application to pick it up.  The ```ExecutionManager``` will also submit a Spark application
with a unique ID for the ```Execution```.  When the Spark application spins up it will look on the network for an
execution with the given ID.  When an ```Execution``` is found the Spark application will start running the
transformation.  As the transformation is running it will send events (metrics/logging) through the ```Execution``` which
sends it to the client.  When the transformation is done the Spark application sends a termination status to the
```Execution``` to stop it.

## Sub Projects
* ```plugin-assembly```
    * Builds the spark-execution-plugin.
* ```addon-assembly```
    * Builds the spark-execution addon containing all modules, plugins and artifacts related to spark-execution.
* ```daemon```
    * Contains code related to the Daemon that gets installed on the edge node
* ```pdi-engines```
    * Different engine implementations (Spark, Mesos, Flink, etc)
* ```pdi-spark-app```
    * Contains the bare bones Spark driver application, native operations and
      lineage generator
* ```core```
    * Contains the core components that allow the PDI to run the Transformations
      on the Spark Engine using Daemon
  
## How to build
--------------
The projects on this repository use the Maven framework.

#### Pre-requisites for building the project:
* Maven, version 3+
* Java JDK 11
* This [settings.xml](https://raw.githubusercontent.com/pentaho/maven-parent-poms/master/maven-support-files/settings.xml) in your <user-home>/.m2 directory

#### Building it

This is a maven project, and to build it use the following command

```
$ mvn clean install
```
Optionally you can specify -Drelease to trigger obfuscation and/or uglification (as needed)

Optionally you can specify -Dmaven.test.skip=true to skip the tests (even though
you shouldn't as you know)

The build result will be a Pentaho package located in ```target```.

#### Transitive Dependency Warnings
There are some warning which populate the build log due to a transitive dependencies.

##### Eclipse SWT
Eclipse SWT has platform specific jars that are needed at runtime. When running PDI, 
the correct jar for the platform will be provided. For this plugin to compile against these jars,
any platform can be used. 

To supply the platform specific jars, the following system property `osgi.platform` can be used:
```
 mvn clean install -DskipTests -Dosgi.platform=gtk.linux.x86_64
```

Example warning:
```
    [WARNING] The POM for org.glassfish.jaxb:jaxb-runtime:jar:2.2.10-b140310.1920 is invalid, transitive dependencies (if any) will not be available: 1 problem was encountered while building the effective model for org.glassfish.jaxb:jaxb-runtime:2.2.10-b140310.1920
    [ERROR] 'dependencyManagement.dependencies.dependency.systemPath' for com.sun:tools:jar must specify an absolute path but is ${tools.jar} @
```

Example dependency tree:
```
    [INFO]
    [INFO] --- dependency:3.1.0:tree (default-cli) @ spark-execution-core ---
    [INFO] com.pentaho.di.engine.spark:spark-execution-core:jar:11.0.0.0-SNAPSHOT
    [INFO] \- pentaho-kettle:kettle-engine:jar:11.0.0.0-SNAPSHOT:compile
    [INFO]    \- org.ehcache:ehcache:jar:jakarta:3.10.8:compile
    [INFO]       \- org.glassfish.jaxb:jaxb-runtime:jar:3.0.0-M5:compile (version selected from constraint [2.2,3))
```


#### Running the tests

__Unit tests__

This will run all unit tests in the project (and sub-modules). To run integration tests as well, see Integration Tests below.

```
$ mvn test
```

If you want to remote debug a single java unit test (default port is 5005):

```
$ cd core
$ mvn test -Dtest=<<YourTest>> -Dmaven.surefire.debug
```

__Integration tests__

In addition to the unit tests, there are integration tests that test cross-module operation. This will run the integration tests.

```
$ mvn verify -DrunITs
```

To run a single integration test:

```
$ mvn verify -DrunITs -Dit.test=<<YourIT>>
```

To run a single integration test in debug mode (for remote debugging in an IDE) on the default port of 5005:

```
$ mvn verify -DrunITs -Dit.test=<<YourIT>> -Dmaven.failsafe.debug
```

To skip test

```
$ mvn clean install -DskipTests
```

To get log as text file

```
$ mvn clean install test >log.txt
```