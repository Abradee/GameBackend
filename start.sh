#!/bin/bash
java -XX:+UseZGC -XX:+ZGenerational -Xms768M -Xmx768M -XX:+AlwaysPreTouch -jar server.jar