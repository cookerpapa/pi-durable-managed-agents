CXXFLAGS ?= -O2
CXXFLAGS += -fPIC -std=c++17 -fvisibility=hidden -pthread -Wall -Wextra -Werror -fstack-protector-strong
LDLIBS += -lrdkafka -ljson-c

pmausage.so: pmausage.cc
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -shared -Wl,-z,now,-z,relro,-z,defs $(LDFLAGS) -o $@ $< $(LDLIBS)

.PHONY: clean
clean:
	rm -f pmausage.so
