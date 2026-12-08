
#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <string.h>
#include <assert.h>
#include <time.h>
#include "udp.h"

#define MAX_MUTED 32
#define MAX_NAME_LEN 50
#define HISTORY_SIZE 15
#define INACTIVE_THRESHOLD 300
#define PING_TIMEOUT 10
#define INITIAL_HEAP_CAPACITY 64

struct client_node 
{
    char name[MAX_NAME_LEN];
    struct sockaddr_in addr;
    struct sockaddr_in muted[MAX_MUTED];
    int muted_count;
    struct client_node *next;
};

struct request_ctx_t 
{
    int sd;
    struct sockaddr_in client_addr;
    char request[BUFFER_SIZE];
};

struct heap_entry
{
    time_t last_active;
    struct sockaddr_in addr;
    int ping_sent;
};

struct client_node *client_list = NULL;
pthread_rwlock_t list_lock = PTHREAD_RWLOCK_INITIALIZER;

char history[HISTORY_SIZE][BUFFER_SIZE];
int history_count = 0;
int history_head = 0;
pthread_rwlock_t history_lock = PTHREAD_RWLOCK_INITIALIZER;

struct heap_entry *activity_heap = NULL;
int heap_size = 0;
int heap_capacity = 0;
pthread_mutex_t heap_lock = PTHREAD_MUTEX_INITIALIZER;

int same_client(struct sockaddr_in a, struct sockaddr_in b) // compares the IP and ports of each
{
    return (a.sin_addr.s_addr == b.sin_addr.s_addr && a.sin_port == b.sin_port);
}

struct client_node *find_by_addr(struct sockaddr_in addr)   // call within the lock
{
    struct client_node *sender = client_list; 
    while (sender != NULL && !same_client(sender->addr, addr))
    {
        sender = sender->next;
    }
    return sender;
}

struct client_node *find_by_name(const char *name)  // call within the lock
{
    struct client_node *sender = client_list; 
    while (sender != NULL && strcmp(sender->name, name) != 0)
    {
        sender = sender->next;
    }
    return sender;
}

int is_muted(struct client_node *receiver, struct sockaddr_in sender_addr)
{
    int muted = 0;
    for (int i = 0; i < receiver->muted_count; i++)
    {
        if (same_client(receiver->muted[i], sender_addr))
        {
            muted = 1;
            return muted;
        }
    }
    return muted;
}

// helper functions to manage the history buffer
void add_to_history(char sent_message[BUFFER_SIZE]) // call within the history wrlock
{
    snprintf(history[history_head], BUFFER_SIZE, "%s", sent_message);
    history_head = (history_head + 1) % HISTORY_SIZE;
    if (history_count < HISTORY_SIZE) history_count++;
}

void send_history(struct request_ctx_t *ctx)    // call within history rdlock
{
    int start = (history_count < HISTORY_SIZE) ? 0 : history_head;  // points to the oldest message in the buffer
    for (int i = 0; i < history_count; i++)
    {
        int idx = (start + i) % HISTORY_SIZE;
        udp_socket_write(ctx->sd, &ctx->client_addr, history[idx], strlen(history[idx]) + 1);
    }
}

// helper functions to manage the min heap
int heap_find(struct sockaddr_in addr) // call with heap_lock held
{
    int i = 0;
    while (i < heap_size && !same_client(activity_heap[i].addr, addr)) i++;
    return (i < heap_size) ? i : -1;    // either returns index or -1 if index not found
}

void heap_swap(int a, int b) // call with heap_lock held
{
    struct heap_entry tmp = activity_heap[a];
    activity_heap[a] = activity_heap[b];
    activity_heap[b] = tmp;
}

void sift_up(int i) // call with heap_lock held
{
    int child = i;
    int parent = (child - 1) / 2;
    while (child > 0 && activity_heap[parent].last_active > activity_heap[child].last_active)
    {
        heap_swap(child, parent);
        child = parent;
        parent = (child - 1) / 2;
    }
}

void sift_down(int i) // call with heap_lock held
{
    int smallest = i;
    int left = 2*i + 1;
    int right = 2*i + 2;
    
    if (left < heap_size && activity_heap[left].last_active < activity_heap[smallest].last_active)
    {
        smallest = left;
    }
    if (right < heap_size && activity_heap[right].last_active < activity_heap[smallest].last_active)
    {
        smallest = right;
    }

    if (smallest == i) return;
    heap_swap(i, smallest);
    sift_down(smallest);
}

int heap_insert(struct sockaddr_in addr)
{
    pthread_mutex_lock(&heap_lock);

    if (heap_size == heap_capacity) 
    {
        int new_cap = (heap_capacity == 0) ? INITIAL_HEAP_CAPACITY : heap_capacity * 2;
        struct heap_entry *tmp = realloc(activity_heap, new_cap * sizeof(*activity_heap));
        if (tmp == NULL)
        {
            pthread_mutex_unlock(&heap_lock);
            return -1;
        }
        activity_heap = tmp;
        heap_capacity = new_cap;
    }

    int i = heap_size;
    activity_heap[i].addr = addr;
    activity_heap[i].last_active = time(NULL);
    activity_heap[i].ping_sent = 0;
    heap_size++;
    sift_up(i);

    pthread_mutex_unlock(&heap_lock);
    return 0;
}

int heap_remove(struct sockaddr_in addr)
{
    pthread_mutex_lock(&heap_lock);

    int i = heap_find(addr);
    if (i < 0) 
    {
        pthread_mutex_unlock(&heap_lock); 
        return -1; 
    }

    heap_size--;    // if "i" was the last element in the heap it will be removed and nothing needs to be reorganised
    if (i != heap_size) 
    {
        activity_heap[i] = activity_heap[heap_size];
        sift_down(i);
        sift_up(i);
    }

    pthread_mutex_unlock(&heap_lock);
    return 0;
}

int heap_update(struct sockaddr_in addr)
{
    pthread_mutex_lock(&heap_lock);

    int i = heap_find(addr);
    if (i < 0) 
    {
        pthread_mutex_unlock(&heap_lock); 
        return -1; 
    }

    activity_heap[i].last_active = time(NULL);
    activity_heap[i].ping_sent = 0;
    sift_down(i);
    pthread_mutex_unlock(&heap_lock);
    return 0;
}

// handler functions
void handle_conn(char username[50], void *arg)
{
    struct request_ctx_t *ctx = (struct request_ctx_t *)arg;
    struct client_node *node = malloc(sizeof(struct client_node));
    if (node == NULL) return;
    node->muted_count = 0;

    strncpy(node->name, username, sizeof(node->name) - 1);
    node->name[sizeof(node->name) - 1] = '\0';
    node->addr = ctx->client_addr;

    pthread_rwlock_wrlock(&list_lock);
    if (find_by_addr(ctx->client_addr) != NULL)   // already connected
    {
        pthread_rwlock_unlock(&list_lock);
        free(node);
        return;
    }
    node->next = client_list;
    client_list = node;
    pthread_rwlock_unlock(&list_lock);

    heap_insert(ctx->client_addr);  // add to the heap

    char reply[BUFFER_SIZE];
    snprintf(reply, BUFFER_SIZE, "Hi %s, you have connected to the chat", username);
    udp_socket_write(ctx->sd, &ctx->client_addr, reply, strlen(reply) + 1);
    printf("%s connected to the chat\n", username);

    pthread_rwlock_rdlock(&history_lock);
    send_history(ctx);
    pthread_rwlock_unlock(&history_lock);
}

void handle_say(const char *msg, struct request_ctx_t *ctx)
{
    pthread_rwlock_rdlock(&list_lock);
    struct client_node *sender = find_by_addr(ctx->client_addr);
    if (sender == NULL) 
    { 
        pthread_rwlock_unlock(&list_lock);
        return;
    }
    
    // format the message
    char sent_message[BUFFER_SIZE];
    snprintf(sent_message, BUFFER_SIZE, "%s: %s", sender->name, msg);

    // send to everyone on the client list who is not muted
    struct client_node *target = client_list;
    while (target != NULL)
    {
        if (!is_muted(target, sender->addr))
        {
            udp_socket_write(ctx->sd, &target->addr, sent_message, strlen(sent_message) + 1);
        }
        target = target->next;
    }
    pthread_rwlock_unlock(&list_lock);

    pthread_rwlock_wrlock(&history_lock);
    add_to_history(sent_message);
    pthread_rwlock_unlock(&history_lock);
}

void handle_sayto(char *content, struct request_ctx_t *ctx)
{
    // split the content to separate the recipient from the message
    char *sep = strchr(content, ' ');
    if (sep == NULL) 
    {
        return;
    }
    *sep = '\0';
    char *message = sep + 1;
    while (*message == ' ') 
    {
        message++;
    }

    pthread_rwlock_rdlock(&list_lock);

    struct client_node *sender = find_by_addr(ctx->client_addr);
    struct client_node *target = find_by_name(content);
    if (sender == NULL || target == NULL) 
    { 
        pthread_rwlock_unlock(&list_lock);
        return;
    }
    
    // format the message
    char sent_message[BUFFER_SIZE];
    snprintf(sent_message, BUFFER_SIZE, "%s: %s", sender->name, message);
    if (!is_muted(target, sender->addr))
    {
        udp_socket_write(ctx->sd, &target->addr, sent_message, strlen(sent_message) + 1);
    }
    pthread_rwlock_unlock(&list_lock);
}

void handle_mute(const char *target_name, struct request_ctx_t *ctx)
{
    pthread_rwlock_wrlock(&list_lock);
    struct client_node *sender = find_by_addr(ctx->client_addr);
    struct client_node *target = find_by_name(target_name);
    if (sender == NULL || target == NULL || is_muted(sender, target->addr) || sender->muted_count >= MAX_MUTED)
    {
        pthread_rwlock_unlock(&list_lock);
        return;
    }
    sender->muted[sender->muted_count] = target->addr;
    sender->muted_count++;
    pthread_rwlock_unlock(&list_lock);
}

void handle_unmute(const char *target_name, struct request_ctx_t *ctx)
{
    pthread_rwlock_wrlock(&list_lock);
    struct client_node *sender = find_by_addr(ctx->client_addr);
    struct client_node *target = find_by_name(target_name);
    if (sender == NULL || target == NULL || !is_muted(sender, target->addr))
    {
        pthread_rwlock_unlock(&list_lock);
        return;
    }

    for (int i = 0; i < sender->muted_count; i++)
    {
        if (same_client(sender->muted[i], target->addr))
        {
            sender->muted[i] = sender->muted[sender->muted_count-1];
            sender->muted_count--;
            break;
        }
    }
    pthread_rwlock_unlock(&list_lock);
}

void handle_rename(const char *new_name, struct request_ctx_t *ctx)
{
    char old_name[MAX_NAME_LEN];
    pthread_rwlock_wrlock(&list_lock);
    struct client_node *user = find_by_addr(ctx->client_addr);
    if (user == NULL) 
    { 
        pthread_rwlock_unlock(&list_lock); return; 
    }
    snprintf(old_name, sizeof(old_name), "%s", user->name);
    strncpy(user->name, new_name, sizeof(user->name) - 1);
    user->name[sizeof(user->name) - 1] = '\0';
    pthread_rwlock_unlock(&list_lock);
    
    char reply[BUFFER_SIZE];
    snprintf(reply, BUFFER_SIZE, "You are now known as %s", new_name);
    udp_socket_write(ctx->sd, &ctx->client_addr, reply, strlen(reply) + 1);
    printf("%s renamed to %s\n", old_name, new_name);
}

void handle_disconn(struct request_ctx_t *ctx)
{
    char username[MAX_NAME_LEN] = " ";

    pthread_rwlock_wrlock(&list_lock);
    struct client_node *curr = client_list, *prev = NULL;
    while (curr != NULL && !same_client(curr->addr, ctx->client_addr))
    {
        prev = curr;
        curr = curr->next;
    }
    if (curr != NULL)
    {
        snprintf(username, sizeof(username), "%s", curr->name);
        if (prev == NULL) client_list = curr->next;
        else prev->next = curr->next;
        free(curr);
    }
    pthread_rwlock_unlock(&list_lock);

    heap_remove(ctx->client_addr);

    char reply[BUFFER_SIZE];
    snprintf(reply, BUFFER_SIZE, "Disconnected. Bye!");
    udp_socket_write(ctx->sd, &ctx->client_addr, reply, strlen(reply) + 1);
    printf("%s disconnected from the chat\n", username);
}

void handle_kick(const char *target_name, struct request_ctx_t *ctx)
{
    if (ntohs(ctx->client_addr.sin_port) != 6666) return; // check for port 6666
    struct sockaddr_in kicked_addr;

    pthread_rwlock_wrlock(&list_lock);
    struct client_node *curr = client_list, *prev = NULL;

    while (curr != NULL && !(strcmp(curr->name, target_name) == 0))
    {
        prev = curr;
        curr = curr->next;
    }
    if (curr == NULL)
    {
        pthread_rwlock_unlock(&list_lock);
        return;
    }
    
    char kickmsg[BUFFER_SIZE];
    snprintf(kickmsg, BUFFER_SIZE, "You have been removed from the chat");
    udp_socket_write(ctx->sd, &curr->addr, kickmsg, strlen(kickmsg) + 1);

    kicked_addr = curr->addr;
    if (prev == NULL) client_list = curr->next;
    else prev->next = curr->next;
    free(curr);

    char broadcast[BUFFER_SIZE];
    snprintf(broadcast, BUFFER_SIZE, "%s has been removed from the chat", target_name);

    struct client_node *temp = client_list;
    while (temp != NULL)
    {
        udp_socket_write(ctx->sd, &temp->addr, broadcast, strlen(broadcast) + 1);
        temp = temp->next;
    }
    pthread_rwlock_unlock(&list_lock);

    heap_remove(kicked_addr);

    printf("%s kicked from the chat\n", target_name);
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
    else if (strcmp(ctx->request, "disconn") == 0)
    {
        handle_disconn(ctx);
    }
    else if (strcmp(ctx->request, "kick") == 0)
    {
        handle_kick(content, ctx);
    }
    else if (strcmp(ctx->request, "say") == 0)
    {
        handle_say(content, ctx);
    }
    else if (strcmp(ctx->request, "sayto") == 0)
    {
        handle_sayto(content, ctx);
    }
    else if (strcmp(ctx->request, "mute") == 0)
    {
        handle_mute(content, ctx);
    }
    else if (strcmp(ctx->request, "unmute") == 0)
    {
        handle_unmute(content, ctx);
    }
    else if (strcmp(ctx->request, "rename") == 0)
    {
        handle_rename(content, ctx);
    }
    
    heap_update(ctx->client_addr);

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
