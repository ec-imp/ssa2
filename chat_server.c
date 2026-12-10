
#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <unistd.h>
#include <string.h>
#include <time.h>
#include "udp.h"

#define MAX_MUTED 32
#define MAX_NAME_LEN 50
#define HISTORY_SIZE 15
#define INACTIVE_THRESHOLD 300
#define PING_TIMEOUT 10
#define INITIAL_HEAP_CAPACITY 64

// these definitions are used for reconnection with state preservation into a txt file
#define SAVED_FILE "saved_states.txt"
#define SAVED_TMP  "saved_states.tmp"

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
    time_t deadline;    // we keep track of when the monitor needs to take action on the entry
    struct sockaddr_in addr;
    int ping_sent;
};

struct history_entry
{
    char sender[MAX_NAME_LEN];    // who said it
    char text[BUFFER_SIZE];       // formatted message, e.g. "Bob: hello"
};

struct saved_state
{
    char name[MAX_NAME_LEN];
    struct sockaddr_in old_addr;
    char muted_names[MAX_MUTED][MAX_NAME_LEN];
    int muted_count;
    struct saved_state *next;
};

enum monitor_action { ACTION_NONE, ACTION_PING, ACTION_REMOVE };    // states for the activity monitor

struct client_node *client_list = NULL;
pthread_rwlock_t list_lock = PTHREAD_RWLOCK_INITIALIZER;

struct history_entry history[HISTORY_SIZE];
int history_count = 0;
int history_head = 0;
pthread_rwlock_t history_lock = PTHREAD_RWLOCK_INITIALIZER;

struct heap_entry *activity_heap = NULL;
int heap_size = 0;
int heap_capacity = 0;
pthread_mutex_t heap_lock = PTHREAD_MUTEX_INITIALIZER;

struct saved_state *saved_list = NULL;   // protected by list_lock

int same_client(struct sockaddr_in a, struct sockaddr_in b) // compares the IP and ports of each
{
    return (a.sin_addr.s_addr == b.sin_addr.s_addr && a.sin_port == b.sin_port);
}

struct client_node *find_by_addr(struct sockaddr_in addr)   // call within the rwlock
{
    struct client_node *sender = client_list; 
    while (sender != NULL && !same_client(sender->addr, addr))
    {
        sender = sender->next;
    }
    return sender;
}

struct client_node *find_by_name(const char *name)  // call within the rwlock
{
    struct client_node *sender = client_list; 
    while (sender != NULL && strcmp(sender->name, name) != 0)
    {
        sender = sender->next;
    }
    return sender;
}

// helper functions for state preservation
void saved_unlink(struct saved_state *target)   // call with list wrlock held
{
    struct saved_state *curr = saved_list, *prev = NULL;
    while (curr != NULL && curr != target)
    {
        prev = curr;
        curr = curr->next;
    }
    if (curr == NULL) return;            // not in the list (shouldn't happen)

    if (prev == NULL) saved_list = curr->next;
    else prev->next = curr->next;
    free(curr);
}

struct saved_state *find_saved_by_addr(struct sockaddr_in addr)  // called with list wrlock held
{
    struct saved_state *user = saved_list; 
    while (user != NULL && !same_client(user->old_addr, addr))
    {
        user = user->next;
    }
    return user;
}

struct saved_state *find_saved_by_name(const char *name)  // called with list wrlock held
{
    struct saved_state *user = saved_list; 
    while (user != NULL && strcmp(user->name, name) != 0)
    {
        user = user->next;
    }
    return user;
}

void write_saved_states(void)   // call with list wrlock held
{
    FILE *fp = fopen(SAVED_TMP, "w");
    if (fp == NULL) return;                        // can't persist: in-memory state still works

    for (struct saved_state *s = saved_list; s != NULL; s = s->next)
    {
        fprintf(fp, "USER %s\n", s->name);
        for (int i = 0; i < s->muted_count; i++)
        {
            fprintf(fp, "MUTE %s\n", s->muted_names[i]);
        }
        fprintf(fp, "END\n");
    }

    fclose(fp);
    rename(SAVED_TMP, SAVED_FILE);                     // atomic replace
}

void load_saved_states(void)   // call once at startup, before any threads
{
    FILE *fp = fopen(SAVED_FILE, "r");
    if (fp == NULL) return;                          // first run: nothing saved yet

    char line[BUFFER_SIZE];
    struct saved_state *current = NULL;              // the entry we're filling in

    while (fgets(line, sizeof(line), fp) != NULL)
    {
        line[strcspn(line, "\n")] = '\0';            // strip the newline

        if (strncmp(line, "USER ", 5) == 0)
        {
            current = malloc(sizeof(*current));
            if (current == NULL) break;
            memset(current, 0, sizeof(*current));     // muted_count = 0, old_addr = all zeros
            snprintf(current->name, MAX_NAME_LEN, "%s", line + 5);
            current->next = saved_list;
            saved_list = current;
        }
        else if (strncmp(line, "MUTE ", 5) == 0)
        {
            if (current == NULL || current->muted_count >= MAX_MUTED) continue;   // malformed or full
            snprintf(current->muted_names[current->muted_count], MAX_NAME_LEN, "%s", line + 5);
            current->muted_count++;
        }
        else if (strcmp(line, "END") == 0)
        {
            current = NULL;                      // block finished
        }
    }

    fclose(fp);
}

void save_client_state(struct client_node *node)   // call with list wrlock held
{
    struct saved_state *s = find_saved_by_name(node->name);

    if (s == NULL)  // new entry in saved list
    {
        s = malloc(sizeof(*s));
        if (s == NULL) return;        // couldn't save: user just won't get state back
        snprintf(s->name, MAX_NAME_LEN, "%s", node->name);
        s->next = saved_list;
        saved_list = s;
    }

    s->old_addr = node->addr;
    s->muted_count = 0;

    for (int i = 0; i < node->muted_count; i++) 
    {
        const char *muted_name = NULL;
        struct client_node *m = find_by_addr(node->muted[i]);

        if (m != NULL) muted_name = m->name;      // muted person is online
        else                                      // offline, but we saved them
        {
            struct saved_state *ms = find_saved_by_addr(node->muted[i]);
            if (ms != NULL) muted_name = ms->name;
        }

        if (muted_name == NULL) continue;       // unknown, drop this mute
        snprintf(s->muted_names[s->muted_count], MAX_NAME_LEN, "%s", muted_name);
        s->muted_count++;
    }

    write_saved_states();
}

void restore_client_state(struct client_node *node) // call with list wrlock held
{
    struct saved_state *s = find_saved_by_name(node->name);
    if (s == NULL) return;

    // add all the old muted addresses for this user back into the node
    for (int i = 0; i < s->muted_count; i++)
    {
        struct client_node *muted_user = find_by_name(s->muted_names[i]);
        if (muted_user != NULL && node->muted_count < MAX_MUTED)
        {
            node->muted[node->muted_count] = muted_user->addr;
            node->muted_count++;
        }
    }

    // If this user was muted by others this loop puts their address back into their muted array
    for (struct client_node *c = client_list; c != NULL; c = c->next)
    {
        for (int i = 0; i < c->muted_count; i++)
        {
            if (same_client(c->muted[i], s->old_addr)) 
            {
                c->muted[i] = node->addr;
            }
        }
    }

    saved_unlink(s);
    write_saved_states();
}

int list_remove_by_addr(struct sockaddr_in addr, char name_out[MAX_NAME_LEN]) // call with list wrlock held; returns 1 if removed
{
    struct client_node *curr = client_list, *prev = NULL;
    while (curr != NULL && !same_client(curr->addr, addr))
    {
        prev = curr;
        curr = curr->next;
    }
    if (curr == NULL) {return 0;}

    snprintf(name_out, MAX_NAME_LEN, "%s", curr->name);
    save_client_state(curr);
    
    if (prev == NULL) client_list = curr->next;
    else prev->next = curr->next;
    free(curr);
    return 1;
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
void add_to_history(const char *sender, const char *sent_message) // call within the history wrlock
{
    snprintf(history[history_head].sender, MAX_NAME_LEN, "%s", sender);
    snprintf(history[history_head].text, BUFFER_SIZE, "%s", sent_message);
    history_head = (history_head + 1) % HISTORY_SIZE;
    if (history_count < HISTORY_SIZE) history_count++;
}

void send_history(struct request_ctx_t *ctx)    // call within history rdlock
{
    int start = (history_count < HISTORY_SIZE) ? 0 : history_head;  // points to the oldest message in the buffer
    for (int i = 0; i < history_count; i++)
    {
        int idx = (start + i) % HISTORY_SIZE;
        udp_socket_write(ctx->sd, &ctx->client_addr, history[idx].text, strlen(history[idx].text) + 1);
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
    while (child > 0 && activity_heap[parent].deadline > activity_heap[child].deadline)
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
    
    if (left < heap_size && activity_heap[left].deadline < activity_heap[smallest].deadline)
    {
        smallest = left;
    }
    if (right < heap_size && activity_heap[right].deadline < activity_heap[smallest].deadline)
    {
        smallest = right;
    }

    if (smallest == i) return;
    heap_swap(i, smallest);
    sift_down(smallest);
}

void heap_remove_at(int i) // call with heap_lock held
{
    heap_size--;    // if "i" was the last element in the heap it will be removed and nothing needs to be reorganised
    if (i != heap_size) 
    {
        activity_heap[i] = activity_heap[heap_size];
        sift_down(i);
        sift_up(i);
    }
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
    activity_heap[i].deadline = time(NULL) + INACTIVE_THRESHOLD;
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

    heap_remove_at(i);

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

    activity_heap[i].deadline = time(NULL) + INACTIVE_THRESHOLD;
    activity_heap[i].ping_sent = 0;
    sift_down(i);
    pthread_mutex_unlock(&heap_lock);
    return 0;
}

enum monitor_action heap_check_root(time_t now, struct sockaddr_in *out)
{
    pthread_mutex_lock(&heap_lock);
    if (heap_size == 0)
    {
        pthread_mutex_unlock(&heap_lock);
        return ACTION_NONE;
    }

    struct heap_entry *root = &activity_heap[0];
    enum monitor_action action = ACTION_NONE;

    if (root->deadline > now)   // check if not past the deadline
    { 
        pthread_mutex_unlock(&heap_lock); 
        return action; 
    }
    
    // past deadline
    if (!root->ping_sent)   // send ping and update the heap
    {
        root->ping_sent = 1;
        *out = root->addr;
        root->deadline = now + PING_TIMEOUT;
        sift_down(0);
        action = ACTION_PING;
    }

    else   // ret-ping not received
    {
        *out = root->addr;
        heap_remove_at(0);
        action = ACTION_REMOVE;
    }

    pthread_mutex_unlock(&heap_lock);
    return action;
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
    restore_client_state(node);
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

    char sender_name[MAX_NAME_LEN];
    snprintf(sender_name, sizeof(sender_name), "%s", sender->name);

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
    add_to_history(sender_name, sent_message);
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
    list_remove_by_addr(ctx->client_addr, username);
    pthread_rwlock_unlock(&list_lock);

    heap_remove(ctx->client_addr);

    char reply[BUFFER_SIZE];
    snprintf(reply, BUFFER_SIZE, MSG_DISCONNECTED);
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
    snprintf(kickmsg, BUFFER_SIZE, MSG_KICKED);
    udp_socket_write(ctx->sd, &curr->addr, kickmsg, strlen(kickmsg) + 1);

    kicked_addr = curr->addr;
    save_client_state(curr);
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

// helper functions for the monitor thread
void monitor_send_ping(int sd, struct sockaddr_in addr)
{
    const char *ping_msg = "ping$";
    udp_socket_write(sd, &addr, ping_msg, strlen(ping_msg) + 1);
}

void monitor_remove_client(int sd, struct sockaddr_in addr)
{
    char name[MAX_NAME_LEN];

    pthread_rwlock_wrlock(&list_lock);
    int removed = list_remove_by_addr(addr, name);
    pthread_rwlock_unlock(&list_lock);

    if (!removed) {return;}

    char kickmsg[BUFFER_SIZE];
    snprintf(kickmsg, BUFFER_SIZE, MSG_INACTIVE);
    udp_socket_write(sd, &addr, kickmsg, strlen(kickmsg) + 1);

    printf("%s was removed for inactivity\n", name);
}

// worker and monitor threads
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

void *monitor_thread(void *arg)
{
    int sd = *((int *) arg);

    while (1)
    {
        sleep(1);   // repeats every second
        time_t now = time(NULL);
        struct sockaddr_in addr;
        enum monitor_action action;

        while ((action = heap_check_root(now, &addr)) != ACTION_NONE)
        {
            if (action == ACTION_PING)  // send ping
            {
                monitor_send_ping(sd, addr);
            }
            else // heap_check_root removed user from heap already; remove them from client_list
            {
                monitor_remove_client(sd, addr);
            }
        }
    }
    return NULL;
}

int main(int argc, char *argv[])
{
    (void)argc;
    (void)argv;
    
    int sd = udp_socket_open(SERVER_PORT);
    if (sd < 0) 
    { 
        perror("udp_socket_open"); 
        return 1; 
    }
    printf("Server is listening on port %d\n", SERVER_PORT);
    
    load_saved_states();

    pthread_t monitor;
    pthread_create(&monitor, NULL, monitor_thread, &sd);
    pthread_detach(monitor);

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
