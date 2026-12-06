
#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <string.h>
#include <assert.h>
#include "udp.h"

struct client_node 
{
    char name[50];
    struct sockaddr_in addr;
    struct client_node *next;
};

struct request_ctx_t 
{
    int sd;
    struct sockaddr_in client_addr;
    char request[BUFFER_SIZE];
};

struct client_node *client_list = NULL;
pthread_rwlock_t list_lock = PTHREAD_RWLOCK_INITIALIZER;

int same_client(struct sockaddr_in a, struct sockaddr_in b) // compares the IP and ports of each
{
    return (a.sin_addr.s_addr == b.sin_addr.s_addr && a.sin_port == b.sin_port);
}

void handle_conn(char username[50], void *arg)
{
    struct request_ctx_t *ctx = (struct request_ctx_t *)arg;
    struct client_node *node = malloc(sizeof(struct client_node));
    if (node == NULL) return;

    strncpy(node->name, username, sizeof(node->name) - 1);
    node->name[sizeof(node->name) - 1] = '\0';
    node->addr = ctx->client_addr;

    pthread_rwlock_wrlock(&list_lock);
    node->next = client_list;
    client_list = node;
    pthread_rwlock_unlock(&list_lock);

    char reply[BUFFER_SIZE];
    snprintf(reply, BUFFER_SIZE, "Hi %s, you have connected to the chat", username);
    udp_socket_write(ctx->sd, &ctx->client_addr, reply, strlen(reply) + 1);
}

void handle_say(const char *msg, struct request_ctx_t *ctx)
{
    pthread_rwlock_rdlock(&list_lock);

    // search for the user
    struct client_node *temp = client_list; 
    while (temp != NULL && !same_client(temp->addr, ctx->client_addr))
    {
        temp = temp->next;
    }
    if (temp == NULL) 
    { 
        pthread_rwlock_unlock(&list_lock);
        return;
    }
    
    // format the message
    char sent_message[BUFFER_SIZE];
    snprintf(sent_message, BUFFER_SIZE, "%s: %s", temp->name, msg);

    // send to everyone on the client list
    struct client_node *temp2 = client_list;
    while (temp2 != NULL)
    {
        udp_socket_write(ctx->sd, &temp2->addr, sent_message, strlen(sent_message) + 1);
        temp2 = temp2->next;
    }

    pthread_rwlock_unlock(&list_lock);
}

void handle_disconn(struct request_ctx_t *ctx)
{
    pthread_rwlock_wrlock(&list_lock);
    struct client_node *curr = client_list, *prev = NULL;

    while (curr != NULL && !same_client(curr->addr, ctx->client_addr))
    {
        prev = curr;
        curr = curr->next;
    }

    if (curr != NULL)
    {
        if (prev == NULL) client_list = curr->next;
        else prev->next = curr->next;
        free(curr);
    }
    pthread_rwlock_unlock(&list_lock);

    char reply[BUFFER_SIZE];
    snprintf(reply, BUFFER_SIZE, "Disconnected. Bye!");
    udp_socket_write(ctx->sd, &ctx->client_addr, reply, strlen(reply) + 1);
}

void *worker_thread(void *arg)
{
    struct request_ctx_t *ctx = (struct request_ctx_t *)arg;

    // split the request to separate the function from the content
    char *sep = strchr(ctx->request, '$');
    if (sep == NULL) 
    {
        free(ctx);
        return NULL;
    }
    *sep = '\0';
    char *content = sep + 1;
    while (*content == ' ') 
    {
        content++;
    }
    
    if (strcmp(ctx->request, "conn") == 0)
    {
        handle_conn(content, ctx);
    }

    if (strcmp(ctx->request, "disconn") == 0)
    {
        handle_disconn(ctx);
    }

    if (strcmp(ctx->request, "say") == 0)
    {
        handle_say(content, ctx);
    }
    
    free(ctx);
    return NULL;
}

int main(int argc, char *argv[])
{
    int sd = udp_socket_open(SERVER_PORT);
    assert(sd > -1);
    printf("Server is listening on port %d\n", SERVER_PORT);

    // Server main loop
    while (1) 
    {
        char client_request[BUFFER_SIZE];     // Storage for request
        struct sockaddr_in client_address;    // Variable to store incoming client's IP address
        int rc = udp_socket_read(sd, &client_address, client_request, BUFFER_SIZE-1);

        // Successfully received an incoming request
        if (rc > 0)
        {
            struct request_ctx_t *ctx = malloc(sizeof(struct request_ctx_t));   // allocate a 
            if (ctx != NULL) 
            {
                ctx->sd = sd;
                ctx->client_addr = client_address;
                memcpy(ctx->request, client_request, rc);
                ctx->request[rc] = '\0';

                pthread_t tid;
                pthread_create(&tid, NULL, worker_thread, ctx);
                pthread_detach(tid);
            }
        }
    }
    return 0;
}
