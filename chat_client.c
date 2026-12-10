
#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <string.h>
#include "udp.h"

#define CLIENT_PORT 0

struct client_ctx_t
{
    int sd;
    struct sockaddr_in server_addr;
    struct sockaddr_in responder_addr;
};

int is_finished(char server_response[BUFFER_SIZE])
{
    return (strcmp(server_response, MSG_DISCONNECTED) == 0 || strcmp(server_response, MSG_KICKED) == 0 || strcmp(server_response, MSG_INACTIVE) == 0);
}

void *sender_thread(void *arg)
{
    struct client_ctx_t *ctx = (struct client_ctx_t *)arg;
    char client_request[BUFFER_SIZE];

    while(1)
    {
        printf("Enter message: ");
        fflush(stdout);
        if (fgets(client_request, BUFFER_SIZE, stdin) == NULL) 
        {
            const char *disconn_msg = "disconn$";
            udp_socket_write(ctx->sd, &ctx->server_addr, disconn_msg, strlen(disconn_msg) + 1);
            break;
        }
        client_request[strcspn(client_request, "\n")] = '\0';
        udp_socket_write(ctx->sd, &ctx->server_addr, client_request, strlen(client_request) + 1);
    }

    return NULL;
}

void *listener_thread(void *arg)
{
    struct client_ctx_t *ctx = (struct client_ctx_t *)arg;
    char server_response[BUFFER_SIZE];

    while (1)
    {
        int rc = udp_socket_read(ctx->sd, &ctx->responder_addr, server_response, BUFFER_SIZE-1);
        if (rc <= 0) continue;
        server_response[rc] = '\0';

        if (strcmp(server_response, "ping$") == 0)
        {
            const char *ping_msg = "ret-ping$";
            udp_socket_write(ctx->sd, &ctx->server_addr, ping_msg, strlen(ping_msg) + 1);
            continue;
        }
        
        printf("\n%s\n", server_response);
        if (is_finished(server_response)) break;
    }

    return NULL;
}

int main(int argc, char *argv[])
{
    int port = argc > 1 ? atoi(argv[1]) : CLIENT_PORT;
    int sd = udp_socket_open(port);
    struct sockaddr_in server_addr;
    int rc = set_socket_addr(&server_addr, "127.0.0.1", SERVER_PORT);

    if (rc < 0) {return 1;} // invalid IP string

    struct client_ctx_t ctx;
    ctx.sd = sd;
    ctx.server_addr = server_addr;

    pthread_t sender_tid, listener_tid;

    pthread_create(&sender_tid, NULL, sender_thread, &ctx);
    pthread_create(&listener_tid, NULL, listener_thread, &ctx);
    pthread_join(listener_tid, NULL);

    return 0;
}
