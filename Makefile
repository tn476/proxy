CC = gcc
CFLAGS = -std=gnu11 -D_GNU_SOURCE -Wall -Wextra -Werror -O2 -g -pthread
SRC = $(wildcard src/*.c)
HDR = $(wildcard src/*.h)
OBJ = $(patsubst src/%.c,build/%.o,$(SRC))
TARGET = proxy

all: $(TARGET)

$(TARGET): $(OBJ)
	$(CC) $(CFLAGS) -o $@ $(OBJ)

build/%.o: src/%.c $(HDR)
	mkdir -p build
	$(CC) $(CFLAGS) -c -o $@ $<

tsan:
	$(CC) -std=gnu11 -D_GNU_SOURCE -Wall -Wextra -Werror -g -O1 -pthread -fsanitize=thread -o proxy_tsan $(SRC)

asan:
	$(CC) -std=gnu11 -D_GNU_SOURCE -Wall -Wextra -Werror -g -O1 -pthread -fsanitize=address -fsanitize=leak -o proxy_asan $(SRC)

clean:
	rm -rf build $(TARGET) proxy_tsan proxy_asan

.PHONY: all clean tsan asan
