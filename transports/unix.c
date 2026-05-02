/*
 * Copyright 2014-2015 iXsystems, Inc.
 * All rights reserved
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted providing that the following conditions
 * are met:
 * 1. Redistributions of source code must retain the above copyright
 *    notice, this list of conditions and the following disclaimer.
 * 2. Redistributions in binary form must reproduce the above copyright
 *    notice, this list of conditions and the following disclaimer in the
 *    documentation and/or other materials provided with the distribution.
 *
 * THIS SOFTWARE IS PROVIDED BY THE AUTHOR ``AS IS'' AND ANY EXPRESS OR
 * IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
 * WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED.  IN NO EVENT SHALL THE AUTHOR BE LIABLE FOR ANY
 * DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
 * DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS
 * OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION)
 * HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT,
 * STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING
 * IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
 * POSSIBILITY OF SUCH DAMAGE.
 *
 */

#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <string.h>
#include <errno.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/stat.h>
#include <stdint.h>
#include <stddef.h>
#include <stdbool.h>
#include <pthread.h>
#include <dispatch/dispatch.h>
#include <xpc/xpc.h>

#include "../xpc_internal.h"

#define SOCKET_DIR "/var/run/xpc"

static int unix_lookup(const char *name, xpc_port_t *local, xpc_port_t *remote);
static int unix_listen(const char *name, xpc_port_t *port);
static int unix_release(xpc_port_t port);
static char *unix_port_to_string(xpc_port_t port);
static int unix_port_compare(xpc_port_t p1, xpc_port_t p2);
static dispatch_source_t unix_create_client_source(xpc_port_t port, void *,
    dispatch_queue_t tq);
static dispatch_source_t unix_create_server_source(xpc_port_t port, void *,
    dispatch_queue_t tq);
static int unix_send(xpc_port_t local, xpc_port_t remote, void *buf,
    size_t len, struct xpc_resource *res, size_t nres);
static int unix_recv(xpc_port_t local, xpc_port_t *remote, void *buf,
    size_t len, struct xpc_resource **res, size_t *nres,
    struct xpc_credentials *creds);

static int
unix_lookup(const char *name, xpc_port_t *port, xpc_port_t *unused)
{
	struct sockaddr_un addr;
	int ret;
	char *path;
	socklen_t addr_len;
	int one = 1;

	(void)unused;

	asprintf(&path, "%s/%s", SOCKET_DIR, name);

	ret = socket(AF_UNIX, SOCK_SEQPACKET, 0);
	if (ret == -1)
		return (-1);
	setsockopt(ret, SOL_SOCKET, SO_PASSCRED, &one, sizeof(one));
	memset(&addr, 0, sizeof(addr));
	addr.sun_family = AF_UNIX;
	strncpy(addr.sun_path, path, sizeof(addr.sun_path));
	addr.sun_path[sizeof(addr.sun_path) - 1] = '\0';
	addr_len = (socklen_t)(offsetof(struct sockaddr_un, sun_path) +
	    strlen(addr.sun_path) + 1);

	if (connect(ret, (struct sockaddr *)&addr,
	    addr_len) != 0) {
		debugf("connect failed: %s", strerror(errno));
		free(path);
		close(ret);
		return (-1);
	}

	free(path);
	*port = (xpc_port_t)(long)ret;
	return (0);
}

static int
unix_listen(const char *name, xpc_port_t *port)
{
	struct sockaddr_un addr;
	char *path;
	int ret;
	socklen_t addr_len;
	int one = 1;

	asprintf(&path, "%s/%s", SOCKET_DIR, name);
	unlink(path);

	memset(&addr, 0, sizeof(addr));
	addr.sun_family = AF_UNIX;
	strncpy(addr.sun_path, path, sizeof(addr.sun_path));
	addr.sun_path[sizeof(addr.sun_path) - 1] = '\0';
	addr_len = (socklen_t)(offsetof(struct sockaddr_un, sun_path) +
	    strlen(addr.sun_path) + 1);

	ret = socket(AF_UNIX, SOCK_SEQPACKET, 0);
	if (ret == -1)
		return (-1);
	setsockopt(ret, SOL_SOCKET, SO_PASSCRED, &one, sizeof(one));

	if (bind(ret, (struct sockaddr *)&addr, addr_len) != 0) {
		debugf("bind failed: %s", strerror(errno));
		free(path);
		close(ret);
		return (-1);
	}

	if (listen(ret, 5) != 0) {
		debugf("listen failed: %s", strerror(errno));
		free(path);
		close(ret);
		return (-1);
	}

	free(path);
	*port = (xpc_port_t)(long)ret;
	return (0);
}

static int
unix_release(xpc_port_t port)
{
	int fd = (int)(intptr_t)port;

	if (fd != -1)
		close(fd);

	return (0);
}

static char *
unix_port_to_string(xpc_port_t port)
{
	int fd = (int)(intptr_t)port;
	char *ret;

	if (fd == -1) {
		asprintf(&ret, "<invalid>");
		return (ret);
	}


	asprintf(&ret, "<%d>", fd);
	return (ret);
}

static int
unix_port_compare(xpc_port_t p1, xpc_port_t p2)
{
	return (int)(intptr_t)p1 == (int)(intptr_t)p2;
}

static dispatch_source_t
unix_create_client_source(xpc_port_t port, void *context, dispatch_queue_t tq)
{
	int fd = (int)(intptr_t)port;
	dispatch_source_t ret;

	ret = dispatch_source_create(DISPATCH_SOURCE_TYPE_READ,
	    (uintptr_t)fd, 0, tq);

	dispatch_set_context(ret, context);
	dispatch_source_set_event_handler_f(ret, xpc_connection_recv_message);
	dispatch_source_set_cancel_handler(ret, ^{
	    shutdown(fd, SHUT_RDWR);
	    close(fd);
	    xpc_connection_destroy_peer(dispatch_get_context(ret));
	});

	return (ret);
}

static dispatch_source_t
unix_create_server_source(xpc_port_t port, void *context, dispatch_queue_t tq)
{
	int fd = (int)(intptr_t)port;
	void *client_ctx;
	dispatch_source_t ret;

	ret = dispatch_source_create(DISPATCH_SOURCE_TYPE_READ,
	    (uintptr_t)fd, 0, tq);
	dispatch_source_set_event_handler(ret, ^{
	    	int sock;
	    	xpc_port_t client_port;
	    	dispatch_source_t client_source;
	    	int one = 1;

	    	sock = accept(fd, NULL, NULL);
	    	if (sock < 0)
	    		return;
	    	setsockopt(sock, SOL_SOCKET, SO_PASSCRED, &one, sizeof(one));
	    	client_port = (xpc_port_t)(long)sock;
	    	client_source = unix_create_client_source(client_port, NULL, tq);
	    	xpc_connection_new_peer(context, client_port, NULL, client_source);
	});

	return (ret);
}

static int
unix_send(xpc_port_t local, xpc_port_t remote, void *buf, size_t len,
    struct xpc_resource *res, size_t nres)
{
	int fd = (int)(intptr_t)local;
	struct msghdr msg;
	struct cmsghdr *cmsg;
	struct iovec iov = { .iov_base = buf, .iov_len = len };
	int i, nfds = 0;

	debugf("local=%s, remote=%s, msg=%p, size=%ld",
	    unix_port_to_string(local), unix_port_to_string(remote),
	    buf, len);

	memset(&msg, 0, sizeof(struct msghdr));
	msg.msg_iov = &iov;
	msg.msg_iovlen = 1;
	msg.msg_controllen = CMSG_SPACE(sizeof(struct ucred));
	msg.msg_control = malloc(msg.msg_controllen);
	if (msg.msg_control == NULL)
		return (-1);

	cmsg = CMSG_FIRSTHDR(&msg);
	cmsg->cmsg_type = SCM_CREDENTIALS;
	cmsg->cmsg_level = SOL_SOCKET;
	cmsg->cmsg_len = CMSG_LEN(sizeof(struct ucred));
	memset(CMSG_DATA(cmsg), 0, sizeof(struct ucred));

	for (i = 0; i < nres; i++) {
		if (res[i].xr_type == XPC_RESOURCE_FD)
			nfds++;
	}

	if (nres > 0) {
		int *fds;

		msg.msg_controllen = CMSG_SPACE(sizeof(struct ucred)) +
		    CMSG_SPACE(nfds * sizeof(int));
		msg.msg_control = realloc(msg.msg_control, msg.msg_controllen);
		if (msg.msg_control == NULL)
			return (-1);
		cmsg = CMSG_FIRSTHDR(&msg);
		cmsg = CMSG_NXTHDR(&msg, cmsg);
		cmsg->cmsg_type = SCM_RIGHTS;
		cmsg->cmsg_level = SOL_SOCKET;
		cmsg->cmsg_len = CMSG_LEN(nfds * sizeof(int));
		fds = (int *)CMSG_DATA(cmsg);

		for (i = 0; i < nres; i++) {
			if (res[i].xr_type == XPC_RESOURCE_FD)
				*fds++ = res[i].xr_fd;
		}
	}

	if (sendmsg(fd, &msg, 0) < 0)
		return (-1);

	free(msg.msg_control);

	return (0);
}

static int
unix_recv(xpc_port_t local, xpc_port_t *remote, void *buf, size_t len,
    struct xpc_resource **res, size_t *nres, struct xpc_credentials *creds)
{
	int fd = (int)(intptr_t)local;
	struct msghdr msg;
	struct cmsghdr *cmsg;
	struct ucred *recv_creds = NULL;
	struct iovec iov = { .iov_base = buf, .iov_len = len };
	int *recv_fds = NULL;
	size_t recv_fds_count = 0;
	ssize_t recvd;

	*nres = 0;
	*res = NULL;

	memset(&msg, 0, sizeof(msg));
	msg.msg_name = NULL;
	msg.msg_namelen = 0;
	msg.msg_iov = &iov;
	msg.msg_iovlen = 1;
	msg.msg_control = malloc(4096);
	msg.msg_controllen = 4096;
	if (msg.msg_control == NULL)
		return (-1);

	recvd = recvmsg(fd, &msg, 0);
	if (recvd < 0) {
		free(msg.msg_control);
		return (-1);
	}

	if (recvd == 0) {
		free(msg.msg_control);
		return (0);
	}

	for (cmsg = CMSG_FIRSTHDR(&msg); cmsg != NULL;
	     cmsg = CMSG_NXTHDR(&msg, cmsg)) {
		if (cmsg->cmsg_type == SCM_CREDENTIALS) {
			recv_creds = (struct ucred *)CMSG_DATA(cmsg);
			continue;
		}

		if (cmsg->cmsg_type == SCM_RIGHTS) {
			recv_fds = (int *)CMSG_DATA(cmsg);
			recv_fds_count = (cmsg->cmsg_len - CMSG_LEN(0)) /
			    sizeof(int);
		}
	}

	if (recv_creds != NULL) {
		creds->xc_remote_pid = recv_creds->pid;
		creds->xc_remote_euid = recv_creds->uid;
		creds->xc_remote_guid = recv_creds->gid;
		debugf("remote pid=%d, uid=%d, gid=%d", recv_creds->pid,
		    recv_creds->uid, recv_creds->gid);

	}

	if (recv_fds != NULL) {
		int i;
		*res = malloc(sizeof(struct xpc_resource) * recv_fds_count);

		for (i = 0; i < recv_fds_count; i++) {
			(*res)[i].xr_type = XPC_RESOURCE_FD;
			(*res)[i].xr_fd = recv_fds[i];
		}
		*nres = recv_fds_count;
	}

	*remote = NULL;
	debugf("local=%s, remote=%s, msg=%p, len=%ld",
	    unix_port_to_string(local), unix_port_to_string(*remote),
	    buf, recvd);
	free(msg.msg_control);

	return (recvd);
}

struct xpc_transport unix_transport = {
    	.xt_name = "unix",
	.xt_listen = unix_listen,
	.xt_lookup = unix_lookup,
	.xt_release = unix_release,
    	.xt_port_to_string = unix_port_to_string,
    	.xt_port_compare = unix_port_compare,
    	.xt_create_server_source = unix_create_server_source,
    	.xt_create_client_source = unix_create_client_source,
	.xt_send = unix_send,
	.xt_recv = unix_recv
};
