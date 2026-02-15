.PHONY: build run run1 run2 clean

JAVA ?= java
JAVAC ?= javac
MAIN = MiniRedisServer
PORT ?= 6379
THREADS ?= 32
DIR ?= data
AOF ?= appendonly.aof
MAXKEYS ?= 100000
LOG ?= server.log

build:
	$(JAVAC) $(MAIN).java

run: build
	$(JAVA) -cp . $(MAIN) --port $(PORT) --threads $(THREADS) --dir $(DIR) --aof $(AOF) --maxkeys $(MAXKEYS) --log $(LOG)

run1: build
	$(JAVA) -cp . $(MAIN) --port 6381 --threads 16 --dir runtime1 --aof appendonly.aof --maxkeys 100000 --log server.log

run2: build
	$(JAVA) -cp . $(MAIN) --port 6382 --threads 16 --dir runtime2 --aof appendonly.aof --maxkeys 100000 --log server.log

clean:
	rm -f $(MAIN).class
