#include <arpa/inet.h>
#include <errno.h>
#include <net/if.h>
#include <netdb.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/signal.h>
#include <sys/socket.h>
#include <unistd.h>

#define EPOLL_EVENT_MAX 32

#define SOCKET_TYPE_LISTEN   0
#define SOCKET_TYPE_INBOUND  1
#define SOCKET_TYPE_OUTBOUND 2

typedef struct socket_ctx_t {
    struct socket_ctx_t *next;
    struct socket_ctx_t *prev;
    int                  fd;
    int                  type;
    bool                 closing;
} socket_ctx_t;

typedef struct listen_ctx_t {
    socket_ctx_t socket_ctx;
    uint16_t     port;
} listen_ctx_t;

typedef struct connected_ctx_t {
    socket_ctx_t            socket_ctx;
    uint8_t                 buffer[BUFSIZ];
    size_t                  buffer_count;
    size_t                  buffer_written;
    struct connected_ctx_t *partner;
} connected_ctx_t;

typedef struct ctx_list_t {
    socket_ctx_t *head;
    socket_ctx_t *free_queue_head;
} ctx_list_t;

bool running = true;

static void        print_error(const char *msg);
static ctx_list_t *ctx_list_new(void);
static void        ctx_list_free(ctx_list_t *ctx_list);
static void       *ctx_new(ctx_list_t *ctx_list, int type, int fd);
static void        ctx_queue_free(ctx_list_t *ctx_list, socket_ctx_t *ctx);
static void        ctx_free(ctx_list_t *ctx_list, socket_ctx_t *ctx);
static bool        start_tcp_listener(int epoll_fd, ctx_list_t *ctx_list, uint16_t port);
static void        stop_signal_handler(int signum);
static void        handle_socket_close(int epoll_fd, ctx_list_t *ctx_list, socket_ctx_t *ctx);
static void        handle_socket_read(int epoll_fd, ctx_list_t *ctx_list, socket_ctx_t *ctx);
static void        handle_socket_write(int epoll_fd, ctx_list_t *ctx_list, socket_ctx_t *ctx);

static void print_error(const char *msg)
{
    fprintf(stderr, "%s failed: %s\n", msg, strerror(errno));
}

static ctx_list_t *ctx_list_new(void)
{
    ctx_list_t *ctx_list = malloc(sizeof(ctx_list_t));
    ctx_list->head = NULL;
    ctx_list->free_queue_head = NULL;
    return ctx_list;
}

static void *ctx_new(ctx_list_t *ctx_list, int type, int fd)
{
    size_t ctx_size;
    if (type == SOCKET_TYPE_LISTEN) {
        ctx_size = sizeof(listen_ctx_t);
    } else if (type == SOCKET_TYPE_INBOUND) {
        ctx_size = sizeof(connected_ctx_t);
    } else if (type == SOCKET_TYPE_OUTBOUND) {
        ctx_size = sizeof(connected_ctx_t);
    } else {
        ctx_size = sizeof(socket_ctx_t);
    }

    socket_ctx_t *ctx = malloc(ctx_size);
    ctx->fd = fd;
    ctx->type = type;
    ctx->prev = NULL;
    ctx->closing = false;
    if (ctx_list->head != NULL) {
        ctx_list->head->prev = ctx;
    }
    ctx->next = ctx_list->head;
    ctx_list->head = ctx;
    return ctx;
}

static void ctx_unlink(ctx_list_t *ctx_list, socket_ctx_t *ctx)
{
    if (ctx_list->head == ctx) {
        ctx_list->head = ctx->next;
    } else {
        ctx->prev->next = ctx->next;
    }

    if (ctx->next != NULL) {
        ctx->next->prev = ctx->prev;
    }
}

static void ctx_queue_free(ctx_list_t *ctx_list, socket_ctx_t *ctx)
{
    if (ctx->closing) {
        return;
    }
    ctx->closing = true;

    ctx_unlink(ctx_list, ctx);
    close(ctx->fd);

    // Free queue is singly linked
    ctx->prev = NULL;
    ctx->next = ctx_list->free_queue_head;
    ctx_list->free_queue_head = ctx;
}

static void ctx_free(ctx_list_t *ctx_list, socket_ctx_t *ctx)
{
    ctx_unlink(ctx_list, ctx);
    close(ctx->fd);
    free(ctx);
}

static void ctx_list_free(ctx_list_t *ctx_list)
{
    while (ctx_list->head != NULL) {
        ctx_free(ctx_list, ctx_list->head);
    }
    free(ctx_list);
}

static bool start_tcp_listener(int epoll_fd, ctx_list_t *ctx_list, uint16_t port)
{
    int listen_fd = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (listen_fd == -1) {
        return false;
    }

    struct sockaddr_in listen_addr = {
        .sin_family = AF_INET,
        .sin_addr = {.s_addr = htonl(INADDR_ANY)},
        .sin_port = htons(port),
    };
    if (bind(listen_fd, (struct sockaddr *)&listen_addr, sizeof(struct sockaddr_in)) != 0) {
        print_error("bind()");
        close(listen_fd);
        return false;
    }

    if (listen(listen_fd, SOMAXCONN) != 0) {
        print_error("listen()");
        close(listen_fd);
        return false;
    }

    listen_ctx_t *ctx = ctx_new(ctx_list, SOCKET_TYPE_LISTEN, listen_fd);
    ctx->port = port;

    struct epoll_event event = {
        .events = EPOLLIN,
        .data.ptr = ctx,
    };
    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, listen_fd, &event) != 0) {
        print_error("epoll_ctl(EPOLL_CTL_ADD)");
        ctx_free(ctx_list, (socket_ctx_t *)ctx);
        return false;
    }

    return true;
}

static void handle_socket_close(int epoll_fd, ctx_list_t *ctx_list, socket_ctx_t *ctx)
{
    if (ctx->closing) {
        return;
    }

    connected_ctx_t *connected_ctx = (connected_ctx_t *)ctx;
    connected_ctx_t *partner_ctx = connected_ctx->partner;

    struct epoll_event null_event = {0};
    epoll_ctl(epoll_fd, EPOLL_CTL_DEL, connected_ctx->socket_ctx.fd, &null_event);
    epoll_ctl(epoll_fd, EPOLL_CTL_DEL, partner_ctx->socket_ctx.fd, &null_event);

    shutdown(connected_ctx->socket_ctx.fd, SHUT_RDWR);
    shutdown(partner_ctx->socket_ctx.fd, SHUT_RDWR);
    ctx_queue_free(ctx_list, (socket_ctx_t *)connected_ctx);
    ctx_queue_free(ctx_list, (socket_ctx_t *)partner_ctx);
}

static void handle_socket_read(int epoll_fd, ctx_list_t *ctx_list, socket_ctx_t *ctx)
{
    if (ctx->closing) {
        return;
    }

    connected_ctx_t *connected_ctx = (connected_ctx_t *)ctx;
    connected_ctx_t *partner_ctx = connected_ctx->partner;
    bool             write_pending = partner_ctx->buffer_count > 0;

    ssize_t read_size = read(ctx->fd, connected_ctx->buffer, sizeof(connected_ctx->buffer));
    if (read_size <= 0) {
        handle_socket_close(epoll_fd, ctx_list, ctx);
        return;
    } else {
        connected_ctx->buffer_written = 0;
        connected_ctx->buffer_count = (size_t)read_size;
    }

    struct epoll_event event = {
        .data.ptr = connected_ctx,
    };
    if (write_pending) {
        event.events = EPOLLOUT | EPOLLRDHUP;
    } else {
        event.events = EPOLLRDHUP;
    }
    epoll_ctl(epoll_fd, EPOLL_CTL_MOD, connected_ctx->socket_ctx.fd, &event);

    struct epoll_event partner_event = {
        .data.ptr = partner_ctx,
    };
    if (write_pending) {
        partner_event.events = EPOLLOUT | EPOLLRDHUP;
    } else {
        partner_event.events = EPOLLIN | EPOLLOUT | EPOLLRDHUP;
    }
    epoll_ctl(epoll_fd, EPOLL_CTL_MOD, partner_ctx->socket_ctx.fd, &partner_event);
}

static void handle_socket_write(int epoll_fd, ctx_list_t *ctx_list, socket_ctx_t *ctx)
{
    if (ctx->closing) {
        return;
    }

    connected_ctx_t *connected_ctx = (connected_ctx_t *)ctx;
    connected_ctx_t *partner_ctx = connected_ctx->partner;
    bool             write_pending = connected_ctx->buffer_count > 0;

    ssize_t write_size = write(ctx->fd, partner_ctx->buffer + partner_ctx->buffer_written,
                               partner_ctx->buffer_count - partner_ctx->buffer_written);

    if (write_size <= 0) {
        handle_socket_close(epoll_fd, ctx_list, ctx);
        return;
    } else {
        partner_ctx->buffer_written += (size_t)write_size;
    }

    if (partner_ctx->buffer_written == partner_ctx->buffer_count) {
        partner_ctx->buffer_count = 0;

        struct epoll_event event = {
            .data.ptr = connected_ctx,
        };
        if (write_pending) {
            event.events = EPOLLRDHUP;
        } else {
            event.events = EPOLLIN | EPOLLRDHUP;
        }
        epoll_ctl(epoll_fd, EPOLL_CTL_MOD, connected_ctx->socket_ctx.fd, &event);

        struct epoll_event partner_event = {
            .data.ptr = partner_ctx,
        };
        if (write_pending) {
            partner_event.events = EPOLLOUT | EPOLLIN | EPOLLRDHUP;
        } else {
            partner_event.events = EPOLLIN | EPOLLRDHUP;
        }
        epoll_ctl(epoll_fd, EPOLL_CTL_MOD, partner_ctx->socket_ctx.fd, &partner_event);
    }
}

static bool accept_tcp_inbound(int epoll_fd, ctx_list_t *ctx_list, listen_ctx_t *listen_ctx,
                               const char *target_host)
{
    struct sockaddr_in client_addr;
    socklen_t          client_addr_len = sizeof(client_addr);
    int                inbound_fd =
        accept(listen_ctx->socket_ctx.fd, (struct sockaddr *)&client_addr, &client_addr_len);

    if (inbound_fd == -1) {
        print_error("accept()");
        return false;
    }

    int outbound_fd = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (outbound_fd == -1) {
        print_error("socket()");
        close(inbound_fd);
        return false;
    }

    struct sockaddr_in target_addr;
    socklen_t          target_addr_len = sizeof(target_addr);

    struct addrinfo hints = {
        .ai_family = AF_INET,
        .ai_socktype = SOCK_STREAM,
        .ai_protocol = IPPROTO_TCP,
    };
    struct addrinfo *results;
    if (getaddrinfo(target_host, NULL, &hints, &results) != 0) {
        print_error("getaddrinfo()");
        close(inbound_fd);
        close(outbound_fd);
        return false;
    }
    if (results == NULL) {
        fprintf(stderr, "No results for \"%s\" with getaddrinfo()\n", target_host);
        freeaddrinfo(results);
        close(inbound_fd);
        close(outbound_fd);
        return false;
    }

    memcpy(&target_addr, results->ai_addr, results->ai_addrlen);
    freeaddrinfo(results);
    target_addr.sin_port = htons(listen_ctx->port);

    if (connect(outbound_fd, (struct sockaddr *)&target_addr, target_addr_len) != 0) {
        print_error("connect()");
        close(inbound_fd);
        close(outbound_fd);
        return false;
    }

    connected_ctx_t *inbound_ctx = ctx_new(ctx_list, SOCKET_TYPE_INBOUND, inbound_fd);
    inbound_ctx->buffer_count = 0;

    connected_ctx_t *outbound_ctx = ctx_new(ctx_list, SOCKET_TYPE_OUTBOUND, outbound_fd);
    outbound_ctx->buffer_count = 0;

    inbound_ctx->partner = outbound_ctx;
    outbound_ctx->partner = inbound_ctx;

    struct epoll_event event = {
        .events = EPOLLIN | EPOLLRDHUP,
    };

    event.data.ptr = inbound_ctx;
    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, inbound_fd, &event) != 0) {
        print_error("epoll_ctl(EPOLL_CTL_ADD)");
        ctx_free(ctx_list, (socket_ctx_t *)inbound_ctx);
        ctx_free(ctx_list, (socket_ctx_t *)outbound_ctx);
        return false;
    }

    event.data.ptr = outbound_ctx;
    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, outbound_fd, &event) != 0) {
        print_error("epoll_ctl(EPOLL_CTL_ADD)");
        ctx_free(ctx_list, (socket_ctx_t *)inbound_ctx);
        ctx_free(ctx_list, (socket_ctx_t *)outbound_ctx);
        return false;
    }

    return true;
}

static void stop_signal_handler(int signum)
{
    running = false;
}

int main(int argc, char **argv)
{
    int         status = EXIT_FAILURE;
    int         epoll_fd = -1;
    ctx_list_t *ctx_list = ctx_list_new();

    if (argc < 2) {
        fprintf(stderr, "usage: %s <target_host>\n", argv[0]);
        goto ERROR;
    }

    struct sigaction sa = {
        .sa_handler = stop_signal_handler,
    };
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    epoll_fd = epoll_create1(0);
    if (epoll_fd == -1) {
        print_error("epoll_create1()");
        goto ERROR;
    }

    if (!start_tcp_listener(epoll_fd, ctx_list, 80)) {
        fprintf(stderr, "Failed to start HTTP listener\n");
        goto ERROR;
    }

    if (!start_tcp_listener(epoll_fd, ctx_list, 443)) {
        fprintf(stderr, "Failed to start HTTPS listener\n");
        goto ERROR;
    }

    if (!start_tcp_listener(epoll_fd, ctx_list, 22)) {
        fprintf(stderr, "Failed to start SSH listener\n");
        goto ERROR;
    }

    struct epoll_event events[EPOLL_EVENT_MAX];
    while (running) {
        int event_count = epoll_wait(epoll_fd, events, EPOLL_EVENT_MAX, 1000);
        if (event_count == -1) {
            print_error("epoll_wait()");
            goto ERROR;
        }

        for (int i = 0; i < event_count; i++) {
            struct epoll_event *event = &events[i];
            socket_ctx_t       *ctx = event->data.ptr;
            if (ctx->type == SOCKET_TYPE_LISTEN) {
                listen_ctx_t *listen_ctx = (listen_ctx_t *)ctx;
                accept_tcp_inbound(epoll_fd, ctx_list, listen_ctx, argv[1]);
            } else if (event->events & (EPOLLERR | EPOLLHUP)) {
                handle_socket_close(epoll_fd, ctx_list, ctx);
            } else if (event->events & EPOLLIN) {
                handle_socket_read(epoll_fd, ctx_list, ctx);
            } else if (event->events & EPOLLOUT) {
                handle_socket_write(epoll_fd, ctx_list, ctx);
            }
        }

        while (ctx_list->free_queue_head != NULL) {
            socket_ctx_t *next = ctx_list->free_queue_head->next;
            free(ctx_list->free_queue_head);
            ctx_list->free_queue_head = next;
        }
    }

    status = EXIT_SUCCESS;

ERROR:
    ctx_list_free(ctx_list);
    if (epoll_fd != -1) {
        close(epoll_fd);
    }
    return status;
}