.DEFAULT_GOAL := all

.PHONY: all
all: build/redirector

.PHONY: clean
clean:
	rm -r build

.PHONY: build
build:
	mkdir -p build

build/redirector: src/main.c build
	gcc src/main.c -o $@