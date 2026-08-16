# Core flags to enable Generational ZGC and lock memory allocation
java -XX:+UseZGC -XX:+ZGenerational -Xms8G -Xmx8G -XX:+AlwaysPreTouch -jar server.jar
