CC = gcc
CFLAGS = -Wall -Werror -std=c11
COMMON =
LDFLAGS =


all: server subscriber

server: server.c $(COMMON)
	$(CC) $(CFLAGS) server.c $(COMMON) -o server $(LDFLAGS)

subscriber: subscriber.c $(COMMON)
	$(CC) $(CFLAGS) subscriber.c $(COMMON) -o subscriber $(LDFLAGS)
	
clean:
	rm -f  server subscriber *.o