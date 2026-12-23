The extra/ folder is included in the daemon's classpath and can be used for:
- Additional Spark dependencies
- Custom libraries
- Runtime JAR additions

JARs placed in this folder will be automatically included when the daemon starts as long as the application.properties configuration points to this directory.
