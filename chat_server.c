
#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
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
    struct client_node *node = (struct client_node *)username;

    strncpy(node->name, username, sizeof(node->name) - 1);
    node->name[sizeof(node->name) - 1] = '\0';
    node->addr = ctx->client_addr;

    pthread_rwlock_wrlock(&list_lock);
    node->next = client_list;
    client_list = node;
    pthread_rwlock_unlock(&list_lock);

    char reply[BUFFER_SIZE];
    snprintf(reply, BUFFER_SIZE, "Hi %s, you have connected to the chat", node->name);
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

int main(int argc, char *argv[])
{
    int sd = udp_socket_open(SERVER_PORT);
    assert(sd > -1);

    // Server main loop
    while (1) 
    {
        // Storage for request and response messages
        char client_request[BUFFER_SIZE], server_response[BUFFER_SIZE];

        // Demo code (remove later)
        printf("Server is listening on port %d\n", SERVER_PORT);

        // Variable to store incoming client's IP address and port
        struct sockaddr_in client_address;
    
        int rc = udp_socket_read(sd, &client_address, client_request, BUFFER_SIZE);

        // Successfully received an incoming request
        if (rc > 0)
        {
            if (rc < BUFFER_SIZE) client_request[rc] = '\0';
            // demo code
            int client_port = ntohs(client_address.sin_port);
            printf("Client port: %d\n", client_port);

            char ip_str[INET_ADDRSTRLEN];
            inet_ntop(AF_INET, &(client_address.sin_addr), ip_str, INET_ADDRSTRLEN);

            snprintf(server_response, BUFFER_SIZE, "Hi, received '%s' from IP %s, port %d\n", client_request, ip_str, client_port);
            strcat(server_response, "\n");

            rc = udp_socket_write(sd, &client_address, server_response, BUFFER_SIZE);

            // Demo code (remove later)
            printf("Request served...\n");
        }
    }

    return 0;
}
