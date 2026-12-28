// Copyright 2023 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package backend

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"net"
	"strings"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/pingcap/tiproxy/lib/util/errors"
	pnet "github.com/pingcap/tiproxy/pkg/proxy/net"
	"github.com/pingcap/tiproxy/pkg/proxy/proxyprotocol"
	"github.com/siddontang/go/hack"
	"go.uber.org/zap"
)

const unknownAuthPlugin = "auth_unknown_plugin"
const requiredFrontendCaps = pnet.ClientProtocol41
const defRequiredBackendCaps = pnet.ClientDeprecateEOF
const ER_INVALID_SEQUENCE = 8052

// maxAuthPacketSize limits buffered client auth packets to avoid OOM.
// It applies to the handshake response and COM_CHANGE_USER. Both carry a user
// name, auth data, schema, auth plugin, and connection attributes. Known clients
// send a few KB. The SSLRequest packet is fixed 32 bytes.
//
// The cap stays below MaxPayloadLen. A first physical fragment longer than the
// cap is either the whole logical packet or the first of several MaxPayloadLen
// fragments. Callers reject it before ReadPacket appends those fragments.
//
// Ref https://dev.mysql.com/doc/dev/mysql-server/9.5.0/page_protocol_connection_phase_packets_protocol_handshake_response.html
const maxAuthPacketSize = 1 << 20

// maxAuthPacketSize must stay below the max physical payload. At or above that
// size, the first fragment of a larger logical packet is MaxPayloadLen and the
// length check can no longer see the bytes that follow.
const _ = uint64(pnet.MaxPayloadLen - maxAuthPacketSize - 1)

// SupportedServerCapabilities is the default supported capabilities. Other server capabilities are not supported.
// TiDB supports ClientDeprecateEOF since v6.3.0.
// TiDB supports ClientCompress and ClientZstdCompressionAlgorithm since v7.2.0.
const SupportedServerCapabilities = pnet.ClientLongPassword | pnet.ClientFoundRows | pnet.ClientConnectWithDB |
	pnet.ClientODBC | pnet.ClientLocalFiles | pnet.ClientInteractive | pnet.ClientLongFlag | pnet.ClientSSL |
	pnet.ClientTransactions | pnet.ClientReserved | pnet.ClientSecureConnection | pnet.ClientMultiStatements |
	pnet.ClientMultiResults | pnet.ClientPluginAuth | pnet.ClientConnectAttrs | pnet.ClientPluginAuthLenencClientData |
	pnet.ClientCompress | pnet.ClientZstdCompressionAlgorithm | requiredFrontendCaps | defRequiredBackendCaps

// Authenticator handshakes with the client and the backend.
type Authenticator struct {
	dbname              string // default database name
	user                string
	attrs               map[string]string
	capability          pnet.Capability
	zstdLevel           int
	collation           uint8
	proxyProtocol       bool
	requireBackendTLS   bool
	getBackendTLSConfig func() *tls.Config
}

func NewAuthenticator(config *BCConfig) *Authenticator {
	auth := &Authenticator{
		proxyProtocol:       config.ProxyProtocol,
		requireBackendTLS:   config.RequireBackendTLS,
		getBackendTLSConfig: config.GetBackendTLSConfig,
	}
	return auth
}

func (auth *Authenticator) writeProxyProtocol(clientIO, backendIO pnet.PacketIO) error {
	if auth.proxyProtocol {
		proxy := clientIO.Proxy()
		if proxy == nil {
			proxy = &proxyprotocol.Proxy{
				SrcAddress: clientIO.RemoteAddr(),
				DstAddress: backendIO.RemoteAddr(),
				Version:    proxyprotocol.ProxyVersion2,
			}
		}
		// either from another proxy or directly from clients, we are acting as a proxy
		proxy.Command = proxyprotocol.ProxyCommandProxy
		backendIO.EnableProxyClient(proxy)
	}
	return nil
}

func (auth *Authenticator) verifyBackendCaps(logger *zap.Logger, backendCapability pnet.Capability) error {
	requiredBackendCaps := defRequiredBackendCaps & auth.capability
	if commonCaps := backendCapability & requiredBackendCaps; commonCaps != requiredBackendCaps {
		// The error cannot be sent to the client because the client only expects an initial handshake packet.
		// The only way is to log it and disconnect.
		logger.Error("require backend capabilities", zap.Stringer("common", commonCaps), zap.Stringer("required", requiredBackendCaps^commonCaps))
		return errors.Wrapf(ErrBackendCap, "require %s from backend", requiredBackendCaps^commonCaps)
	}
	if auth.requireBackendTLS && (backendCapability&pnet.ClientSSL == 0) {
		return ErrBackendNoTLS
	}
	return nil
}

type backendIOGetter func(ctx context.Context, cctx ConnContext, resp *pnet.HandshakeResp) (pnet.PacketIO, error)

func (auth *Authenticator) handshakeFirstTime(ctx context.Context, logger *zap.Logger, cctx ConnContext, clientIO pnet.PacketIO, handshakeHandler HandshakeHandler,
	getBackendIO backendIOGetter, frontendTLSConfig, backendTLSConfig *tls.Config) error {
	clientIO.ResetSequence()
	proxyCapability := handshakeHandler.GetCapability()
	if frontendTLSConfig == nil {
		proxyCapability ^= pnet.ClientSSL
	}

	var salt [20]byte
	if err := pnet.GenerateSalt(&salt); err != nil {
		return err
	}

	cid, _ := cctx.Value(ConnContextKeyConnID).(uint64)
	if err := clientIO.WritePacket(pnet.MakeInitialHandshake(proxyCapability, salt, pnet.AuthNativePassword, handshakeHandler.GetServerVersion(), cid), true); err != nil {
		return err
	}
	pkt, err := readClientHandshakePacket(clientIO)
	if err != nil {
		return err
	}
	// The first packet is either `HandshakeResponse` or `SSLRequest`. They are both at least 32 bytes.
	// Ref https://dev.mysql.com/doc/dev/mysql-server/8.0.44/page_protocol_connection_phase_packets_protocol_handshake_response.html
	// Ref https://dev.mysql.com/doc/dev/mysql-server/8.0.44/page_protocol_connection_phase_packets_protocol_ssl_request.html
	// The following logic will panic if the length is less than 32, so we check it here.
	if len(pkt) < 32 {
		return errors.Wrap(ErrClientHandshake, mysql.ErrMalformPacket)
	}
	isSSL := pnet.ParseSSLRequestOrHandshakeResp(pkt)
	frontendCapability := pnet.Capability(binary.LittleEndian.Uint32(pkt))
	if isSSL {
		if _, err = clientIO.ServerTLSHandshake(frontendTLSConfig); err != nil {
			return errors.Wrap(ErrClientHandshake, err)
		}
		pkt, err = readClientHandshakePacket(clientIO)
		if err != nil {
			return err
		}
		frontendCapabilityResponse := pnet.Capability(binary.LittleEndian.Uint32(pkt))
		if frontendCapability != frontendCapabilityResponse {
			common := frontendCapability & frontendCapabilityResponse
			logger.Warn("frontend capabilities differs between SSL request and handshake response", zap.Stringer("common", common), zap.Stringer("ssl", frontendCapability^common), zap.Stringer("resp", frontendCapabilityResponse^common))
			// Some drivers don't set ClientSSL in the second packet, but the HandshakeHandler wants the real capability.
			binary.LittleEndian.PutUint32(pkt, frontendCapability.Uint32())
		}
	}
	if commonCaps := frontendCapability & requiredFrontendCaps; commonCaps != requiredFrontendCaps {
		logger.Error("require frontend capabilities", zap.Stringer("common", commonCaps), zap.Stringer("required", requiredFrontendCaps))
		if writeErr := clientIO.WritePacket(pnet.MakeErrPacket(mysql.NewDefaultError(mysql.ER_NOT_SUPPORTED_AUTH_MODE)), true); writeErr != nil {
			return writeErr
		}
		return errors.Wrapf(ErrClientCap, "require %s from frontend", requiredFrontendCaps&^commonCaps)
	}
	commonCaps := frontendCapability & proxyCapability
	if frontendCapability^commonCaps != 0 {
		logger.Debug("frontend send capabilities unsupported by proxy", zap.Stringer("frontend", frontendCapability^commonCaps), zap.Stringer("proxy", proxyCapability^commonCaps))
	}
	auth.capability = commonCaps
	if auth.capability&pnet.ClientPluginAuth == 0 {
		logger.Warn("frontend may not support plugin auth", zap.Stringer("capability", commonCaps))
		// Some clients (e.g. node/mysql) support ClientAuthPlugin but don't have the capability set correctly.
		// Always set it to ensure capability.
		auth.capability |= pnet.ClientPluginAuth
	}

	if isSSL {
		cctx.SetValue(ConnContextKeyTLSState, clientIO.TLSConnectionState())
	}
	clientResp, err := pnet.ParseHandshakeResponse(pkt)
	var warning *errors.Warning
	if errors.As(err, &warning) {
		logger.Warn("parse handshake response encounters error", zap.Error(err))
	} else if err != nil {
		return err
	}
	if err = handshakeHandler.HandleHandshakeResp(cctx, clientResp); err != nil {
		return errors.Wrap(err, ErrProxyErr)
	}
	auth.user = clientResp.User
	auth.dbname = clientResp.DB
	auth.collation = clientResp.Collation
	auth.attrs = clientResp.Attrs
	auth.zstdLevel = clientResp.ZstdLevel

RECONNECT:

	// In case of testing, backendIO is passed manually that we don't want to bother with the routing logic.
	backendIO, err := getBackendIO(ctx, cctx, clientResp)
	if err != nil {
		return err
	}
	backendIO.ResetSequence()

	// write proxy header
	if err := auth.writeProxyProtocol(clientIO, backendIO); err != nil {
		return err
	}

	// read backend initial handshake
	serverPkt, backendCapability, err := auth.readInitialHandshake(backendIO)
	if err != nil {
		if pnet.IsMySQLError(err) {
			if writeErr := clientIO.WritePacket(serverPkt, true); writeErr != nil {
				return writeErr
			}
		}
		return err
	}

	if err := auth.verifyBackendCaps(logger, backendCapability); err != nil {
		return err
	}

	if common := proxyCapability & backendCapability; (proxyCapability^common)&^pnet.ClientSSL != 0 {
		// TODO: need to do negotiation with backend
		// 1. proxyCapability &= backendCapability
		// 2. binary.LittleEndian.PutUint32(backendHandshake, proxyCapability.Uint32())
		//
		// it should exchange caps with the backend
		// but TiDB does not send all of its supported capabilities
		// thus we must ignore server capabilities
		// however, I will log something
		logger.Debug("backend does not support capabilities from proxy", zap.Stringer("proxy", proxyCapability^common), zap.Stringer("backend", backendCapability^common))
	}

	// forward client handshake resp
	if err := auth.writeAuthHandshake(
		backendIO, backendTLSConfig, backendCapability,
		// Send an unknown auth plugin so that the backend will request the auth data again.
		// Copy the auth data so that the backend can set correct `using password` in the error message.
		unknownAuthPlugin, clientResp.AuthData, 0,
	); err != nil {
		return err
	}

	// forward other packets
	pluginName := ""
	pktIdx := 0
loop:
	for {
		serverPkt, err := backendIO.ReadPacket()
		if err != nil {
			return err
		}
		var packetErr *mysql.MyError
		if serverPkt[0] == pnet.ErrHeader.Byte() {
			packetErr = pnet.ParseErrorPacket(serverPkt)
			if handshakeHandler.HandleHandshakeErr(cctx, packetErr) {
				logger.Warn("handle handshake error, start reconnect", zap.Error(packetErr))
				if closeErr := backendIO.Close(); closeErr != nil {
					logger.Warn("close backend error", zap.Error(closeErr))
				}
				goto RECONNECT
			}
		}
		err = clientIO.WritePacket(serverPkt, true)
		if err != nil {
			return err
		}
		if packetErr != nil {
			return handleHandshakeError(pktIdx, packetErr)
		}

		pktIdx++
		switch serverPkt[0] {
		case pnet.OKHeader.Byte():
			if err := setCompress(clientIO, auth.capability, auth.zstdLevel); err != nil {
				return errors.Wrap(err, ErrClientHandshake)
			}
			if err := setCompress(backendIO, auth.capability&backendCapability, auth.zstdLevel); err != nil {
				return errors.Wrap(err, ErrBackendHandshake)
			}
			return nil
		default: // mysql.AuthSwitchRequest, ShaCommand
			if serverPkt[0] == pnet.AuthSwitchHeader.Byte() {
				pluginName = string(serverPkt[1 : bytes.IndexByte(serverPkt[1:], 0)+1])
			} else if serverPkt[0] == 1 && pluginName == pnet.AuthCachingSha2Password && len(serverPkt) == 2 && serverPkt[1] == 3 {
				// caching_sha2_password fast path
				continue loop
			}
			if _, err = clientIO.ForwardPacketTo(backendIO, 0); err != nil {
				return err
			}
		}
	}
}

func readClientHandshakePacket(clientIO pnet.PacketIO) ([]byte, error) {
	_, firstPktLen, err := clientIO.PeekPacketFirstByte()
	if err != nil {
		return nil, err
	}
	if firstPktLen > maxAuthPacketSize {
		return nil, errors.Wrapf(pnet.ErrPacketTooLarge, "handshake packet exceeds %d bytes", maxAuthPacketSize)
	}
	return clientIO.ReadPacket()
}

// handshake with backend directly without the clientIO
func (auth *Authenticator) handshakeWithBackend(ctx context.Context, logger *zap.Logger, cctx ConnContext, handshakeHandler HandshakeHandler,
	username, password, dbName string, getBackendIO backendIOGetter, backendTLSConfig *tls.Config) error {
	backendIO, err := getBackendIO(ctx, cctx, &pnet.HandshakeResp{User: username})
	if err != nil {
		return err
	}
	pkt, err := backendIO.ReadPacket()
	if err != nil {
		return err
	}
	initialHandshake := pnet.ParseInitialHandshake(pkt)
	authData, err := pnet.GenerateAuthResp(password, initialHandshake.AuthPlugin, initialHandshake.Salt[:])
	if err != nil {
		return err
	}
	auth.user = username
	auth.dbname = dbName
	auth.capability = handshakeHandler.GetCapability() | pnet.ClientConnectWithDB
	auth.collation = pnet.Collation
	if err = auth.writeAuthHandshake(backendIO, backendTLSConfig, initialHandshake.Capability, initialHandshake.AuthPlugin, authData, 0); err != nil {
		return err
	}
	for {
		if pkt, err = backendIO.ReadPacket(); err != nil {
			return err
		}
		switch pkt[0] {
		case pnet.OKHeader.Byte():
			return nil
		case pnet.AuthSwitchHeader.Byte():
			idx := bytes.IndexByte(pkt[1:], 0)
			authPlugin := string(pkt[1 : idx+1])
			salt := pkt[idx+2 : len(pkt)-1]
			if len(salt) != 20 {
				return mysql.ErrMalformPacket
			}
			if authData, err = pnet.GenerateAuthResp(password, authPlugin, salt); err != nil {
				return err
			}
			if err = backendIO.WritePacket(authData, true); err != nil {
				return err
			}
		case pnet.ShaCommand:
			if err = backendIO.WritePacket(authData, true); err != nil {
				return err
			}
		case pnet.ErrHeader.Byte():
			return pnet.ParseErrorPacket(pkt)
		default:
			return mysql.ErrMalformPacket
		}
	}
}

func (auth *Authenticator) handshakeSecondTime(logger *zap.Logger, clientIO, backendIO pnet.PacketIO, backendTLSConfig *tls.Config, sessionToken string) error {
	if len(sessionToken) == 0 {
		return errors.Wrapf(ErrBackendHandshake, "session token is empty")
	}

	// write proxy header
	if err := auth.writeProxyProtocol(clientIO, backendIO); err != nil {
		return err
	}

	_, backendCapability, err := auth.readInitialHandshake(backendIO)
	if err != nil {
		return err
	}

	if err := auth.verifyBackendCaps(logger, backendCapability); err != nil {
		return err
	}

	if err = auth.writeAuthHandshake(
		backendIO, backendTLSConfig, backendCapability,
		pnet.AuthTiDBSessionToken, hack.Slice(sessionToken), pnet.ClientPluginAuth,
	); err != nil {
		return err
	}

	if err = auth.handleSecondAuthResult(backendIO); err == nil {
		if err = setCompress(backendIO, auth.capability&backendCapability, auth.zstdLevel); err != nil {
			return errors.Wrap(err, ErrBackendHandshake)
		}
	}
	return errors.Wrap(err, ErrBackendHandshake)
}

func (auth *Authenticator) readInitialHandshake(backendIO pnet.PacketIO) (serverPkt []byte, capability pnet.Capability, err error) {
	if serverPkt, err = backendIO.ReadPacket(); err != nil {
		err = errors.Wrap(err, ErrBackendHandshake)
		return
	}
	if pnet.IsErrorPacket(serverPkt[0]) {
		err = errors.Wrap(pnet.ParseErrorPacket(serverPkt), ErrBackendHandshake)
		return
	}
	initialHandshake := pnet.ParseInitialHandshake(serverPkt)
	capability = initialHandshake.Capability
	return
}

func (auth *Authenticator) writeAuthHandshake(
	backendIO pnet.PacketIO,
	backendTLSConfig *tls.Config,
	backendCapability pnet.Capability,
	authPlugin string,
	authData []byte,
	authCap pnet.Capability,
) error {
	// Always handshake with SSL enabled and enable auth_plugin.
	resp := &pnet.HandshakeResp{
		User:       auth.user,
		DB:         auth.dbname,
		Attrs:      auth.attrs,
		Collation:  auth.collation,
		AuthData:   authData,
		Capability: auth.capability&backendCapability | authCap,
		AuthPlugin: authPlugin,
		ZstdLevel:  auth.zstdLevel,
	}

	if len(resp.Attrs) > 0 {
		resp.Capability |= pnet.ClientConnectAttrs
	}

	// The CA may rotate during login or routing. Resolve it for each attempt,
	// including authentication retries and session migration.
	if auth.getBackendTLSConfig != nil {
		backendTLSConfig = auth.getBackendTLSConfig()
	}
	var pkt []byte
	var enableTLS bool
	if auth.requireBackendTLS {
		if backendTLSConfig == nil {
			return ErrProxyNoTLS
		}
		enableTLS = true
	} else {
		// When client TLS is disabled, also disables proxy TLS.
		enableTLS = auth.capability&pnet.ClientSSL != 0 && backendCapability&pnet.ClientSSL != 0 && backendTLSConfig != nil
	}
	if enableTLS {
		resp.Capability |= pnet.ClientSSL
		pkt = pnet.MakeHandshakeResponse(resp)
		// write SSL Packet
		if err := backendIO.WritePacket(pkt[:32], true); err != nil {
			return errors.Wrap(err, ErrBackendHandshake)
		}
		// Send TLS / SSL request packet. The server must have supported TLS.
		tcfg := backendTLSConfig.Clone()
		host, err := backendTLSServerName(backendIO)
		if err != nil {
			return errors.Wrap(err, ErrBackendHandshake)
		}
		// PacketIO.RemoteAddr is the dial address. In Kubernetes that is usually
		// the advertise DNS name, which is what the backend certificate SAN contains.
		tcfg.ServerName = host
		if err := backendIO.ClientTLSHandshake(tcfg); err != nil {
			// tiproxy pp enabled, tidb pp disabled, tls enabled => tls handshake encounters unrecognized packet
			// tiproxy pp disabled, tidb pp enabled, tls enabled => tls handshake encounters unrecognized packet
			return errors.Wrap(err, ErrBackendPPV2)
		}
	} else {
		resp.Capability &= ^pnet.ClientSSL
		pkt = pnet.MakeHandshakeResponse(resp)
	}

	// write handshake resp
	if err := backendIO.WritePacket(pkt, true); err != nil {
		return errors.Wrap(err, ErrBackendHandshake)
	}
	return nil
}

func (auth *Authenticator) handleSecondAuthResult(backendIO pnet.PacketIO) error {
	data, err := backendIO.ReadPacket()
	if err != nil {
		return err
	}

	switch data[0] {
	case pnet.OKHeader.Byte():
		return nil
	case pnet.ErrHeader.Byte():
		return pnet.ParseErrorPacket(data)
	default: // mysql.AuthSwitchRequest, ShaCommand:
		return errors.Wrapf(mysql.ErrMalformPacket, "read unexpected command: %#x", data[0])
	}
}

// changeUser is called once the client sends COM_CHANGE_USER.
func (auth *Authenticator) changeUser(req *pnet.ChangeUserReq) {
	auth.user = req.User
	auth.dbname = req.DB
	auth.attrs = req.Attrs
}

// updateCurrentDB is called once the client sends COM_INIT_DB or `use db`.
// The proxy cannot send the original dbname to TiDB in the second handshake because the original db may be dropped.
func (auth *Authenticator) updateCurrentDB(db string) {
	auth.dbname = db
}

func (auth *Authenticator) ConnInfo() []zap.Field {
	fields := pnet.Attr2ZapFields(auth.attrs)
	fields = append(fields, zap.Uint32("capability", auth.capability.Uint32()), zap.Bool("proxy-protocol", auth.proxyProtocol))
	return fields
}

func setCompress(packetIO pnet.PacketIO, capability pnet.Capability, zstdLevel int) error {
	algorithm := pnet.CompressionNone
	if capability&pnet.ClientCompress > 0 {
		algorithm = pnet.CompressionZlib
	} else if capability&pnet.ClientZstdCompressionAlgorithm > 0 {
		algorithm = pnet.CompressionZstd
	}
	return packetIO.SetCompressionAlgorithm(algorithm, zstdLevel)
}

// handleHandshakeError tries to recognize the error and report more friendly messages.
func handleHandshakeError(pktIdx int, packetErr *mysql.MyError) error {
	if pktIdx == 0 {
		// PPV2 errors only appear in the first packet

		// mysql ERROR 1156: Got packets out of order (proxy ppv2 = true)
		if packetErr.Code == mysql.ER_NET_PACKETS_OUT_OF_ORDER ||
			// tidb ERROR 8052: invalid sequence, received 10 while expecting 1 (proxy ppv2 = true, db ppv2  = false)
			packetErr.Code == ER_INVALID_SEQUENCE {
			return errors.Wrap(packetErr, ErrBackendPPV2)
		}
		// tidb ERROR 1105: invalid PROXY Protocol Header (proxy ppv2 = false,  db ppv2  = true, db ppv2 fallback = false)
		// 1105 is UNKNOWN_ERR, so we judge the error by messages
		if strings.Contains(packetErr.Message, "PROXY Protocol") {
			return ErrBackendPPV2
		}
	}
	return errors.Wrap(packetErr, ErrClientAuthFail)
}

// backendTLSServerName returns the host checked against the backend certificate SAN.
// Backend PacketIO stores the dial address in RemoteAddr so a DNS name is preserved
// after the TCP connection resolves it to an IP.
func backendTLSServerName(backendIO pnet.PacketIO) (string, error) {
	if backendIO == nil || backendIO.RemoteAddr() == nil {
		return "", errors.New("backend address is empty")
	}
	addr := backendIO.RemoteAddr().String()
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return "", errors.Wrapf(err, "parse backend address %s", addr)
	}
	if host == "" {
		return "", errors.Errorf("backend address %s has empty host", addr)
	}
	return host, nil
}
