#ifndef SESSION_H
#define SESSION_H

#include "cache.h"
#include "server.h"

int session_start(server_t *srv, int fd);
void session_handle(session_t *session);
void session_destroy_all(server_t *srv);
void session_wake(waiter_t *waiter);
void session_reject(int fd, int status);

#endif
