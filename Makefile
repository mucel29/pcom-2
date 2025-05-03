CC = gcc
CFLAGS = -Wall -Werror -std=c11 -g
COMMON = message.c
SERVER = pubsub.c
CLIENT =
LDFLAGS = -lm


all: server subscriber

server: server.c $(COMMON) $(SERVER)
	$(CC) $(CFLAGS) server.c $(COMMON) $(SERVER) -o server $(LDFLAGS)

subscriber: subscriber.c $(COMMON) $(CLIENT)
	$(CC) $(CFLAGS) subscriber.c $(COMMON) $(CLIENT) -o subscriber $(LDFLAGS)
	
clean:
	rm -f  server subscriber *.o