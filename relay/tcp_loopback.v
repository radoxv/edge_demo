// Zero-heap, cross-platform loopback (127.0.0.1) TCP socket primitives for
// edge_demo.relay. Avoids vlib/net internal GC-mode allocations so -gc none
// ASan/LSan/UBSan and TSan run with 0 leaks and 0 races on Linux and Windows.
module relay

import base.errors
import time

$if !windows {
	#include <sys/types.h>
	#include <sys/socket.h>
	#include <netinet/in.h>
	#include <netinet/tcp.h>
	#include <poll.h>
	#include <unistd.h>
	#include <errno.h>

	struct C.in_addr {
	mut:
		s_addr u32
	}

	struct C.sockaddr_in {
	mut:
		sin_family u16
		sin_port   u16
		sin_addr   C.in_addr
		sin_zero   [8]u8
	}

	struct C.pollfd {
	mut:
		fd      i32
		events  i16
		revents i16
	}

	fn C.socket(domain i32, typ i32, protocol i32) i32
	fn C.setsockopt(sockfd i32, level i32, optname i32, optval voidptr, optlen u32) i32
	fn C.bind(sockfd i32, addr voidptr, addrlen u32) i32
	fn C.listen(sockfd i32, backlog i32) i32
	fn C.accept(sockfd i32, addr voidptr, addrlen &u32) i32
	fn C.connect(sockfd i32, addr voidptr, addrlen u32) i32
	fn C.getsockname(sockfd i32, addr voidptr, addrlen &u32) i32
	fn C.send(sockfd i32, buf voidptr, len uint, flags i32) C.ptrdiff_t
	fn C.recv(sockfd i32, buf voidptr, len uint, flags i32) C.ptrdiff_t
	fn C.poll(fds &C.pollfd, nfds u64, timeout i32) i32
	fn C.close(fd i32) i32
	fn C.htons(hostshort u16) u16
	fn C.ntohs(netshort u16) u16
	fn C.htonl(hostlong u32) u32
} $else {
	#flag windows -lws2_32
	#include <winsock2.h>
	#include <ws2tcpip.h>

	struct C.in_addr {
	mut:
		s_addr u32
	}

	struct C.sockaddr_in {
	mut:
		sin_family u16
		sin_port   u16
		sin_addr   C.in_addr
		sin_zero   [8]u8
	}

	struct C.WSAPOLLFD {
	mut:
		fd      u64
		events  i16
		revents i16
	}

	fn C.WSAStartup(wVersionRequired u16, lpWSAData voidptr) i32
	fn C.socket(af i32, typ i32, protocol i32) u64
	fn C.setsockopt(s u64, level i32, optname i32, optval &char, optlen i32) i32
	fn C.bind(s u64, name voidptr, namelen i32) i32
	fn C.listen(s u64, backlog i32) i32
	fn C.accept(s u64, addr voidptr, addrlen &i32) u64
	fn C.connect(s u64, name voidptr, namelen i32) i32
	fn C.getsockname(s u64, name voidptr, namelen &i32) i32
	fn C.send(s u64, buf &char, len i32, flags i32) i32
	fn C.recv(s u64, buf &char, len i32, flags i32) i32
	fn C.WSAPoll(fdArray &C.WSAPOLLFD, fds u32, timeout i32) i32
	fn C.closesocket(s u64) i32
	fn C.htons(hostshort u16) u16
	fn C.ntohs(netshort u16) u16
	fn C.htonl(hostlong u32) u32
}

const loopback_ipv4_host = u32(0x7f000001)

struct LoopbackSock {
mut:
	fd_nix   i32 = -1
	sock_win u64
	valid    bool
}

fn (s LoopbackSock) is_valid() bool {
	return s.valid
}

fn ensure_sockets_init() {
	$if windows {
		mut wsa := [512]u8{}
		_ = C.WSAStartup(u16(0x0202), voidptr(&wsa[0]))
	}
}

fn make_loopback_addr(port u16) C.sockaddr_in {
	mut addr := C.sockaddr_in{}
	addr.sin_family = u16(C.AF_INET)
	addr.sin_port = C.htons(port)
	addr.sin_addr = C.in_addr{
		s_addr: C.htonl(loopback_ipv4_host)
	}
	return addr
}

fn set_tcp_nodelay(sock LoopbackSock) {
	mut one := i32(1)
	$if !windows {
		_ = C.setsockopt(sock.fd_nix, C.IPPROTO_TCP, C.TCP_NODELAY, voidptr(&one), u32(sizeof(i32)))
	} $else {
		_ = C.setsockopt(sock.sock_win, C.IPPROTO_TCP, C.TCP_NODELAY, &char(&one), i32(sizeof(i32)))
	}
}

fn tcp_close(mut sock LoopbackSock) {
	if !sock.valid {
		return
	}
	sock.valid = false
	$if !windows {
		if sock.fd_nix >= 0 {
			_ = C.close(sock.fd_nix)
			sock.fd_nix = -1
		}
	} $else {
		_ = C.closesocket(sock.sock_win)
		sock.sock_win = 0
	}
}

fn tcp_listen_loopback(port u16) !(LoopbackSock, u16) {
	ensure_sockets_init()
	mut addr := make_loopback_addr(port)
	$if !windows {
		fd := C.socket(C.AF_INET, C.SOCK_STREAM, 0)
		if fd < 0 {
			return errors.new_literal(err_io_failed, .unavailable, 'failed to create loopback listener socket')
		}
		mut one := i32(1)
		_ = C.setsockopt(fd, C.SOL_SOCKET, C.SO_REUSEADDR, voidptr(&one), u32(sizeof(i32)))
		if C.bind(fd, voidptr(&addr), u32(sizeof(C.sockaddr_in))) != 0 {
			_ = C.close(fd)
			return errors.new_literal(err_io_failed, .unavailable, 'failed to bind loopback listener socket')
		}
		if C.listen(fd, 16) != 0 {
			_ = C.close(fd)
			return errors.new_literal(err_io_failed, .unavailable, 'failed to listen on loopback socket')
		}
		mut bound := C.sockaddr_in{}
		mut blen := u32(sizeof(C.sockaddr_in))
		if C.getsockname(fd, voidptr(&bound), &blen) != 0 {
			_ = C.close(fd)
			return errors.new_literal(err_io_failed, .unavailable, 'failed to query bound loopback port')
		}
		bound_port := C.ntohs(bound.sin_port)
		return LoopbackSock{
			fd_nix: fd
			valid:  true
		}, bound_port
	} $else {
		invalid := ~u64(0)
		s := C.socket(C.AF_INET, C.SOCK_STREAM, 0)
		if s == invalid {
			return errors.new_literal(err_io_failed, .unavailable, 'failed to create loopback listener socket')
		}
		mut one := i32(1)
		_ = C.setsockopt(s, C.SOL_SOCKET, C.SO_REUSEADDR, &char(&one), i32(sizeof(i32)))
		if C.bind(s, voidptr(&addr), i32(sizeof(C.sockaddr_in))) != 0 {
			_ = C.closesocket(s)
			return errors.new_literal(err_io_failed, .unavailable, 'failed to bind loopback listener socket')
		}
		if C.listen(s, 16) != 0 {
			_ = C.closesocket(s)
			return errors.new_literal(err_io_failed, .unavailable, 'failed to listen on loopback socket')
		}
		mut bound := C.sockaddr_in{}
		mut blen := i32(sizeof(C.sockaddr_in))
		if C.getsockname(s, voidptr(&bound), &blen) != 0 {
			_ = C.closesocket(s)
			return errors.new_literal(err_io_failed, .unavailable, 'failed to query bound loopback port')
		}
		bound_port := C.ntohs(bound.sin_port)
		return LoopbackSock{
			sock_win: s
			valid:    true
		}, bound_port
	}
}

fn tcp_poll_readable(sock LoopbackSock, timeout_ms i32) !int {
	if !sock.valid {
		return errors.new_literal(err_not_connected, .closed, 'socket is not connected')
	}
	$if !windows {
		mut pfd := C.pollfd{
			fd:      sock.fd_nix
			events:  i16(C.POLLIN)
			revents: 0
		}
		for {
			rc := C.poll(&pfd, 1, timeout_ms)
			if rc < 0 {
				if C.errno == C.EINTR {
					continue
				}
				return errors.new_literal(err_io_failed, .unavailable, 'socket poll failed')
			}
			return int(rc)
		}
	} $else {
		mut pfd := C.WSAPOLLFD{
			fd:      sock.sock_win
			events:  i16(C.POLLRDNORM)
			revents: 0
		}
		rc := C.WSAPoll(&pfd, 1, timeout_ms)
		if rc < 0 {
			return errors.new_literal(err_io_failed, .unavailable, 'socket poll failed')
		}
		return int(rc)
	}
	return 0
}

fn tcp_accept_loopback(listener LoopbackSock, timeout_ms i32) !(LoopbackSock, bool) {
	ready := tcp_poll_readable(listener, timeout_ms)!
	if ready == 0 {
		return LoopbackSock{}, false
	}
	$if !windows {
		mut cli_addr := C.sockaddr_in{}
		mut clen := u32(sizeof(C.sockaddr_in))
		cfd := C.accept(listener.fd_nix, voidptr(&cli_addr), &clen)
		if cfd < 0 {
			return LoopbackSock{}, false
		}
		s := LoopbackSock{
			fd_nix: cfd
			valid:  true
		}
		set_tcp_nodelay(s)
		return s, true
	} $else {
		invalid := ~u64(0)
		mut cli_addr := C.sockaddr_in{}
		mut clen := i32(sizeof(C.sockaddr_in))
		cs := C.accept(listener.sock_win, voidptr(&cli_addr), &clen)
		if cs == invalid {
			return LoopbackSock{}, false
		}
		s := LoopbackSock{
			sock_win: cs
			valid:    true
		}
		set_tcp_nodelay(s)
		return s, true
	}
}

fn tcp_dial_loopback(port u16) !LoopbackSock {
	if port == 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'loopback TCP port must be positive')
	}
	ensure_sockets_init()
	mut addr := make_loopback_addr(port)
	$if !windows {
		fd := C.socket(C.AF_INET, C.SOCK_STREAM, 0)
		if fd < 0 {
			return errors.new_literal(err_io_failed, .unavailable, 'failed to create loopback client socket')
		}
		if C.connect(fd, voidptr(&addr), u32(sizeof(C.sockaddr_in))) != 0 {
			_ = C.close(fd)
			return errors.new_literal(err_io_failed, .unavailable, 'failed to connect to loopback TCP port')
		}
		s := LoopbackSock{
			fd_nix: fd
			valid:  true
		}
		set_tcp_nodelay(s)
		return s
	} $else {
		invalid := ~u64(0)
		s := C.socket(C.AF_INET, C.SOCK_STREAM, 0)
		if s == invalid {
			return errors.new_literal(err_io_failed, .unavailable, 'failed to create loopback client socket')
		}
		if C.connect(s, voidptr(&addr), i32(sizeof(C.sockaddr_in))) != 0 {
			_ = C.closesocket(s)
			return errors.new_literal(err_io_failed, .unavailable, 'failed to connect to loopback TCP port')
		}
		res := LoopbackSock{
			sock_win: s
			valid:    true
		}
		set_tcp_nodelay(res)
		return res
	}
}

fn tcp_poll_writable(sock LoopbackSock, timeout_ms i32) !int {
	if !sock.valid {
		return errors.new_literal(err_not_connected, .closed, 'socket is not connected')
	}
	$if !windows {
		mut pfd := C.pollfd{
			fd:      sock.fd_nix
			events:  i16(C.POLLOUT)
			revents: 0
		}
		for {
			rc := C.poll(&pfd, 1, timeout_ms)
			if rc < 0 {
				if C.errno == C.EINTR {
					continue
				}
				return errors.new_literal(err_io_failed, .unavailable, 'socket write poll failed')
			}
			return int(rc)
		}
	} $else {
		mut pfd := C.WSAPOLLFD{
			fd:      sock.sock_win
			events:  i16(C.POLLWRNORM)
			revents: 0
		}
		rc := C.WSAPoll(&pfd, 1, timeout_ms)
		if rc < 0 {
			return errors.new_literal(err_io_failed, .unavailable, 'socket write poll failed')
		}
		return int(rc)
	}
	return 0
}

fn tcp_read_exact(sock LoopbackSock, mut dst []u8, offset int, count int, timeout_ms i32) ! {
	if !sock.valid {
		return errors.new_literal(err_not_connected, .closed, 'socket is not connected')
	}
	if count == 0 {
		return
	}
	if offset < 0 || count < 0 || offset > dst.len || count > dst.len - offset {
		return errors.new_literal(err_limit_exceeded, .invalid_input, 'tcp_read_exact out of bounds')
	}
	// Enforce a single monotonic absolute deadline across all partial reads (Adv-M7).
	budget_ns := if timeout_ms > 0 { u64(timeout_ms) * u64(1_000_000) } else { u64(0) }
	start_ns := time.sys_mono_now()
	mut got := 0
	for got < count {
		now_ns := time.sys_mono_now()
		elapsed := if now_ns >= start_ns { now_ns - start_ns } else { u64(0) }
		if elapsed > budget_ns {
			return errors.new_literal(err_timeout, .timeout, 'loopback TCP read deadline exceeded')
		}
		rem_ns := budget_ns - elapsed
		rem_ms := i32((rem_ns + u64(999_999)) / u64(1_000_000))
		ready := tcp_poll_readable(sock, if rem_ms > 0 { rem_ms } else { i32(1) })!
		if ready == 0 {
			return errors.new_literal(err_timeout, .timeout, 'loopback TCP read timed out')
		}
		rem := count - got
		$if !windows {
			ptr := unsafe { voidptr(&dst[offset + got]) }
			n := C.recv(sock.fd_nix, ptr, uint(rem), 0)
			if n < 0 {
				if C.errno == C.EINTR {
					continue
				}
				return errors.new_literal(err_io_failed, .unavailable, 'loopback TCP recv failed')
			}
			if n == 0 {
				return errors.new_literal(err_not_connected, .closed, 'loopback TCP peer closed connection')
			}
			got += int(n)
		} $else {
			ptr := unsafe { &char(&dst[offset + got]) }
			n := C.recv(sock.sock_win, ptr, i32(rem), 0)
			if n < 0 {
				return errors.new_literal(err_io_failed, .unavailable, 'loopback TCP recv failed')
			}
			if n == 0 {
				return errors.new_literal(err_not_connected, .closed, 'loopback TCP peer closed connection')
			}
			got += int(n)
		}
	}
}

fn tcp_write_all_bounded(sock LoopbackSock, src []u8, timeout_ms i32) ! {
	if !sock.valid {
		return errors.new_literal(err_not_connected, .closed, 'socket is not connected')
	}
	budget_ns := if timeout_ms > 0 { u64(timeout_ms) * u64(1_000_000) } else { u64(2_000_000_000) }
	start_ns := time.sys_mono_now()
	mut sent := 0
	for sent < src.len {
		now_ns := time.sys_mono_now()
		elapsed := if now_ns >= start_ns { now_ns - start_ns } else { u64(0) }
		if elapsed > budget_ns {
			return errors.new_literal(err_timeout, .timeout, 'loopback TCP write deadline exceeded')
		}
		rem_ns := budget_ns - elapsed
		rem_ms := i32((rem_ns + u64(999_999)) / u64(1_000_000))
		ready := tcp_poll_writable(sock, if rem_ms > 0 { rem_ms } else { i32(1) })!
		if ready == 0 {
			return errors.new_literal(err_timeout, .timeout, 'loopback TCP write timed out')
		}
		rem := src.len - sent
		$if !windows {
			ptr := unsafe { voidptr(&src[sent]) }
			mut flags := i32(0)
			$if linux {
				flags = i32(C.MSG_NOSIGNAL)
			}
			n := C.send(sock.fd_nix, ptr, uint(rem), flags)
			if n < 0 {
				if C.errno == C.EINTR {
					continue
				}
				return errors.new_literal(err_io_failed, .unavailable, 'loopback TCP send failed')
			}
			if n == 0 {
				return errors.new_literal(err_not_connected, .closed, 'loopback TCP write returned 0')
			}
			sent += int(n)
		} $else {
			ptr := unsafe { &char(&src[sent]) }
			n := C.send(sock.sock_win, ptr, i32(rem), 0)
			if n <= 0 {
				return errors.new_literal(err_io_failed, .unavailable, 'loopback TCP send failed')
			}
			sent += int(n)
		}
	}
}

fn tcp_write_all(sock LoopbackSock, src []u8) ! {
	tcp_write_all_bounded(sock, src, 2000)!
}
