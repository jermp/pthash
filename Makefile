# A plain alternative to CMake: the pthash tool (src/build.cpp), its man page, and installation.
INCS = -Iinclude -Iexternal/bits/include -Iexternal/bits/external/essentials/include \
       -Iexternal/mm_file/include -Iexternal/xxHash -Iexternal/cmd_line_parser/include -Isrc
CXXFLAGS = -std=c++17 -Wall -Wextra -Wno-missing-braces -Wno-unused-function -march=native -g
OPT = -O3
DESTDIR =
PREFIX ?= /usr/local
ALL_H = $(shell find include external/bits/include external/bits/external/essentials/include -name \*.hpp)

.PHONY: all test test-matrix bench clean install
all: pthash example example-c example-inc

pthash: src/build.cpp src/util.hpp $(ALL_H)
	$(CXX) $(CXXFLAGS) $(OPT) $(INCS) -o $@ src/build.cpp -lpthread
example: src/example.cpp src/util.hpp $(ALL_H)
	$(CXX) $(CXXFLAGS) $(OPT) $(INCS) -o $@ src/example.cpp -lpthread
example-c: src/example-c.cpp src/util.hpp $(ALL_H)
	$(CXX) $(CXXFLAGS) $(OPT) $(INCS) -o $@ src/example-c.cpp -lpthread
pthash-example.hpp: example-c
	./example-c
example-inc: src/example-inc.cpp pthash-example.hpp $(ALL_H)
	$(CXX) $(CXXFLAGS) $(OPT) $(INCS) -I. -o $@ src/example-inc.cpp

test: example-inc
	./example-inc
test-matrix: pthash
	test/compiled_matrix.sh ./pthash
bench: pthash
	script/run_static_benchmark.sh ./pthash

pthash.1: pthash pthash.1.inc
	help2man --no-discard-stderr -s 1 -N -o $@ -i pthash.1.inc ./pthash

install: pthash pthash.1
	mkdir -p $(DESTDIR)$(PREFIX)/bin
	cp pthash $(DESTDIR)$(PREFIX)/bin/
	mkdir -p $(DESTDIR)$(PREFIX)/include/pthash
	cd include && find . -name \*.hpp -exec install -D -m 644 {} $(DESTDIR)$(PREFIX)/include/pthash/{} \;
	# the dependencies, for -I$(PREFIX)/include/pthash
	install -m 644 external/bits/include/*.hpp external/bits/external/essentials/include/*.hpp \
	  external/xxHash/xxhash.h external/xxHash/xxh3.h $(DESTDIR)$(PREFIX)/include/pthash/
	cp -r external/mm_file/include/mm_file $(DESTDIR)$(PREFIX)/include/pthash/
	mkdir -p $(DESTDIR)$(PREFIX)/share/doc/pthash
	cp README.md $(DESTDIR)$(PREFIX)/share/doc/pthash/
	mkdir -p $(DESTDIR)$(PREFIX)/share/man/man1
	cp pthash.1 $(DESTDIR)$(PREFIX)/share/man/man1/

clean:
	-rm -f pthash example example-c example-inc pthash-example.hpp pthash-example-keys.dat
