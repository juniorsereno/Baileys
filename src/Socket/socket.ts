import { Boom } from '@hapi/boom'
import { randomBytes } from 'crypto'
import { URL } from 'url'
import { promisify } from 'util'
import { proto } from '../../WAProto/index.js'
import {
	DEF_CALLBACK_PREFIX,
	DEF_TAG_PREFIX,
	INITIAL_PREKEY_COUNT,
	MIN_PREKEY_COUNT,
	NOISE_WA_HEADER,
	OFFLINE_BATCH_DEBOUNCE_MS,
	OFFLINE_BATCH_SIZE,
	PROCESSABLE_HISTORY_TYPES,
	TimeMs,
	UPLOAD_TIMEOUT
} from '../Defaults'
import {
	type LIDMapping,
	type MediaConnInfo,
	type NewChatMessageCapInfo,
	QueryIds,
	ReachoutTimelockEnforcementType,
	type ReachoutTimelockState,
	type SocketConfig
} from '../Types'
import { DisconnectReason, XWAPaths } from '../Types'
import {
	addTransactionCapability,
	aesEncryptCTR,
	bindWaitForConnectionUpdate,
	buildPairingQRData,
	bytesToCrockford,
	configureSuccessfulPairing,
	Curve,
	DEF_MEDIA_HOST,
	delay,
	derivePairingCodeKey,
	generateLoginNode,
	generateMdTagPrefix,
	generateRegistrationNode,
	getCodeFromWSError,
	getCompanionPlatformId,
	getErrorCodeFromStreamError,
	getNextPreKeysNode,
	makeEventBuffer,
	makeNoiseHandler,
	promiseTimeout,
	signedKeyPair,
	xmppSignedPreKey
} from '../Utils'
import { makeMutex } from '../Utils/make-mutex'
import {
	assertNodeErrorFree,
	type BinaryNode,
	binaryNodeToString,
	encodeBinaryNode,
	getAllBinaryNodeChildren,
	getBinaryNodeChild,
	getBinaryNodeChildren,
	isLidUser,
	jidDecode,
	jidEncode,
	S_WHATSAPP_NET
} from '../WABinary'
import { BinaryInfo } from '../WAM/BinaryInfo.js'
import { USyncQuery, USyncUser } from '../WAUSync/'
import { WebSocketClient } from './Client'
import { executeWMexQuery } from './mex.js'
import { hasPausedSince, watchPauses } from './pause-watch'

/**
 * Connects to WA servers and performs:
 * - simple queries (no retry mechanism, wait for connection establishment)
 * - listen to messages and emit events
 * - query phone connection
 */

export const makeSocket = (config: SocketConfig) => {
	const {
		waWebSocketUrl,
		connectTimeoutMs,
		logger,
		keepAliveIntervalMs,
		browser,
		auth: authState,
		printQRInTerminal,
		defaultQueryTimeoutMs,
		transactionOpts,
		qrTimeout,
		makeSignalRepository
	} = config

	const publicWAMBuffer = new BinaryInfo()

	let serverTimeOffsetMs = 0

	const uqTagId = generateMdTagPrefix()
	const generateMessageTag = () => `${uqTagId}${epoch++}`

	if (printQRInTerminal) {
		logger.warn(
			{},
			'⚠️ The printQRInTerminal option has been deprecated. You will no longer receive QR codes in the terminal automatically. Please listen to the connection.update event yourself and handle the QR your way. You can remove this message by removing this opttion. This message will be removed in a future version.'
		)
	}

	if (browser[1].toLocaleLowerCase().includes('android')) {
		logger.warn(
			'⚠️ Using the Android browser is experimental and may lead to unexpected behavior. Use at your own risk.'
		)
	}

	const syncDisabled =
		PROCESSABLE_HISTORY_TYPES.map(syncType => config.shouldSyncHistoryMessage({ syncType })).filter(x => x === false)
			.length === PROCESSABLE_HISTORY_TYPES.length
	if (syncDisabled) {
		logger.warn(
			'⚠️ DANGER: DISABLING ALL SYNC BY shouldSyncHistoryMsg PREVENTS BAILEYS FROM ACCESSING INITIAL LID MAPPINGS, LEADING TO INSTABILIY AND SESSION ERRORS'
		)
	}

	const url = typeof waWebSocketUrl === 'string' ? new URL(waWebSocketUrl) : waWebSocketUrl

	if (config.mobile || url.protocol === 'tcp:') {
		throw new Boom('Mobile API is not supported anymore', { statusCode: DisconnectReason.loggedOut })
	}

	if (url.protocol === 'wss' && authState?.creds?.routingInfo) {
		url.searchParams.append('ED', authState.creds.routingInfo.toString('base64url'))
	}

	/** ephemeral key pair used to encrypt/decrypt communication. Unique for each connection */
	const ephemeralKeyPair = Curve.generateKeyPair()
	/** WA noise protocol wrapper */
	const noise = makeNoiseHandler({
		keyPair: ephemeralKeyPair,
		NOISE_HEADER: NOISE_WA_HEADER,
		logger,
		routingInfo: authState?.creds?.routingInfo,
		certificateRoot: config.noiseCertificateRoot
	})

	const ws = new WebSocketClient(url, config)

	ws.connect()

	const sendPromise = promisify(ws.send)
	/** send a raw buffer */
	const sendRawMessage = async (data: Uint8Array | Buffer) => {
		if (!ws.isOpen) {
			throw new Boom('Connection Closed', { statusCode: DisconnectReason.connectionClosed })
		}

		const bytes = noise.encodeFrame(data)
		await promiseTimeout<void>(connectTimeoutMs, async (resolve, reject) => {
			try {
				await sendPromise.call(ws, bytes)
				resolve()
			} catch (error) {
				reject(error)
			}
		})
	}

	/** send a binary node */
	const sendNode = (frame: BinaryNode) => {
		if (logger.level === 'trace') {
			logger.trace({ xml: binaryNodeToString(frame), msg: 'xml send' })
		}

		const buff = encodeBinaryNode(frame)
		return sendRawMessage(buff)
	}

	/**
	 * Wait for a message with a certain tag to be received
	 * @param msgId the message tag to await
	 * @param timeoutMs timeout after which the promise will reject
	 */
	const waitForMessageInternal = async <T>(msgId: string, timeoutMs = defaultQueryTimeoutMs, signal?: AbortSignal) => {
		let cancel: (() => void) | undefined
		let onRecv: ((data: T) => void) | undefined
		let onErr: ((err: Error) => void) | undefined
		try {
			const result = await promiseTimeout<T>(timeoutMs, (resolve, reject) => {
				onRecv = data => {
					resolve(data)
				}

				onErr = err => {
					reject(
						err ||
							new Boom('Connection Closed', {
								statusCode: DisconnectReason.connectionClosed
							})
					)
				}

				cancel = () => reject(new Boom('Query Cancelled'))
				signal?.addEventListener('abort', cancel, { once: true })
				ws.on(`TAG:${msgId}`, onRecv)
				ws.on('close', onErr)
				ws.on('error', onErr)

				return cancel
			})
			return result
		} catch (error) {
			// Catch timeout and return undefined instead of throwing
			if (!signal && error instanceof Boom && error.output?.statusCode === DisconnectReason.timedOut) {
				logger?.warn?.({ msgId }, 'timed out waiting for message')
				return undefined
			}

			throw error
		} finally {
			if (cancel) signal?.removeEventListener('abort', cancel)
			if (onRecv) ws.off(`TAG:${msgId}`, onRecv)
			if (onErr) {
				ws.off('close', onErr)
				ws.off('error', onErr)
			}
		}
	}

	const waitForMessage = <T>(msgId: string, timeoutMs = defaultQueryTimeoutMs) =>
		waitForMessageInternal<T>(msgId, timeoutMs)

	/** send a query, and wait for its response. auto-generates message ID if not provided */
	const query = async (node: BinaryNode, timeoutMs?: number) => {
		if (!node.attrs.id) {
			node.attrs.id = generateMessageTag()
		}

		const msgId = node.attrs.id

		const result = await promiseTimeout<any>(timeoutMs, async (resolve, reject) => {
			const result = waitForMessage(msgId, timeoutMs).catch(reject)
			sendNode(node)
				.then(async () => resolve(await result))
				.catch(reject)
		})

		if (result && 'tag' in result) {
			assertNodeErrorFree(result)
		}

		return result
	}

	let mediaConn: MediaConnInfo | undefined
	let mediaHost: string = DEF_MEDIA_HOST
	const mediaConnMutex = makeMutex()

	const refreshMediaConn = (forceGet = false): Promise<MediaConnInfo> =>
		mediaConnMutex.mutex(async () => {
			if (mediaConn && !forceGet && Date.now() - mediaConn.fetchDate.getTime() <= mediaConn.ttl * 1000) {
				return mediaConn
			}

			const result = await query({
				tag: 'iq',
				attrs: {
					type: 'set',
					xmlns: 'w:m',
					to: S_WHATSAPP_NET
				},
				content: [{ tag: 'media_conn', attrs: {} }]
			})
			const mediaConnNode = getBinaryNodeChild(result, 'media_conn')!
			const node: MediaConnInfo = {
				hosts: getBinaryNodeChildren(mediaConnNode, 'host').map(({ attrs }) => ({
					hostname: attrs.hostname!,
					maxContentLengthBytes: +attrs.maxContentLengthBytes!
				})),
				auth: mediaConnNode.attrs.auth!,
				ttl: +mediaConnNode.attrs.ttl!,
				fetchDate: new Date()
			}
			logger.debug('fetched media conn')
			if (node.hosts[0]) {
				mediaHost = node.hosts[0].hostname
			}

			mediaConn = node
			return node
		})

	const getMediaHost = () => mediaHost

	// Validate current key-bundle on server; on failure, trigger pre-key upload and rethrow
	const digestKeyBundle = async (): Promise<void> => {
		const res = await query({
			tag: 'iq',
			attrs: { to: S_WHATSAPP_NET, type: 'get', xmlns: 'encrypt' },
			content: [{ tag: 'digest', attrs: {} }]
		})
		const digestNode = getBinaryNodeChild(res, 'digest')
		if (!digestNode) {
			await uploadPreKeys()
			throw new Error('encrypt/get digest returned no digest node')
		}
	}

	// Rotate our signed pre-key on server; on failure, run digest as fallback and rethrow
	const rotateSignedPreKey = async (): Promise<void> => {
		const newId = (creds.signedPreKey.keyId || 0) + 1
		const skey = await signedKeyPair(creds.signedIdentityKey, newId)
		await query({
			tag: 'iq',
			attrs: { to: S_WHATSAPP_NET, type: 'set', xmlns: 'encrypt' },
			content: [
				{
					tag: 'rotate',
					attrs: {},
					content: [xmppSignedPreKey(skey)]
				}
			]
		})
		// Persist new signed pre-key in creds
		ev.emit('creds.update', { signedPreKey: skey })
	}

	const executeUSyncQuery = async (usyncQuery: USyncQuery) => {
		if (usyncQuery.protocols.length === 0) {
			throw new Boom('USyncQuery must have at least one protocol')
		}

		// todo: validate users, throw WARNING on no valid users
		// variable below has only validated users
		const validUsers = usyncQuery.users

		const userNodes = validUsers.map(user => {
			return {
				tag: 'user',
				attrs: {
					jid: !user.phone ? user.id : undefined
				},
				content: usyncQuery.protocols.map(a => a.getUserElement(user)).filter(a => a !== null)
			} as BinaryNode
		})

		const listNode: BinaryNode = {
			tag: 'list',
			attrs: {},
			content: userNodes
		}

		const queryNode: BinaryNode = {
			tag: 'query',
			attrs: {},
			content: usyncQuery.protocols.map(a => a.getQueryElement())
		}
		const iq = {
			tag: 'iq',
			attrs: {
				to: S_WHATSAPP_NET,
				type: 'get',
				xmlns: 'usync'
			},
			content: [
				{
					tag: 'usync',
					attrs: {
						context: usyncQuery.context,
						mode: usyncQuery.mode,
						sid: generateMessageTag(),
						last: 'true',
						index: '0'
					},
					content: [queryNode, listNode]
				}
			]
		}

		const result = await query(iq)

		return usyncQuery.parseUSyncQueryResult(result)
	}

	const onWhatsApp = async (...phoneNumber: string[]) => {
		let usyncQuery = new USyncQuery()

		let contactEnabled = false
		for (const jid of phoneNumber) {
			if (isLidUser(jid)) {
				logger?.warn('LIDs are not supported with onWhatsApp')
				continue
			} else {
				if (!contactEnabled) {
					contactEnabled = true
					usyncQuery = usyncQuery.withContactProtocol()
				}

				const phone = `+${jid.replace('+', '').split('@')[0]?.split(':')[0]}`
				usyncQuery.withUser(new USyncUser().withPhone(phone))
			}
		}

		if (usyncQuery.users.length === 0) {
			return [] // return early without forcing an empty query
		}

		const results = await executeUSyncQuery(usyncQuery)

		if (results) {
			return results.list.filter(a => !!a.contact).map(({ contact, id }) => ({ jid: id, exists: contact as boolean }))
		}
	}

	const pnFromLIDUSync = async (jids: string[]): Promise<LIDMapping[] | undefined> => {
		const usyncQuery = new USyncQuery().withLIDProtocol().withContext('background')

		for (const jid of jids) {
			if (isLidUser(jid)) {
				logger?.warn('LID user found in LID fetch call')
				continue
			} else {
				usyncQuery.withUser(new USyncUser().withId(jid))
			}
		}

		if (usyncQuery.users.length === 0) {
			return [] // return early without forcing an empty query
		}

		const results = await executeUSyncQuery(usyncQuery)

		if (results) {
			return results.list.filter(a => !!a.lid).map(({ lid, id }) => ({ pn: id, lid: lid as string }))
		}

		return []
	}

	const ev = makeEventBuffer(logger)

	const { creds } = authState
	// add transaction capability
	const keys = addTransactionCapability(authState.keys, logger, transactionOpts)
	const signalRepository = makeSignalRepository({ creds, keys }, logger, pnFromLIDUSync)

	let lastDateRecv: Date
	let epoch = 1
	let keepAliveReq: NodeJS.Timeout
	let keepAliveGeneration = 0
	let arrivals = 0
	let stopWatchingPauses: (() => void) | undefined
	const SILENT_SECONDS_AFTER_PAUSE = 10
	const pendingPings = new Set<AbortController>()
	let qrTimer: NodeJS.Timeout
	let renderCurrentPairingQR: (() => void) | undefined
	let closed = false

	/** true between the offline_preview and the offline end marker of the current connection */
	let offlineCatchUpActive = false
	/** offline stanzas received since the last offline_batch request */
	let offlineStanzasSinceRequest = 0
	let offlineBatchTimer: NodeJS.Timeout | undefined

	const socketEndHandlers: Array<(error: Error | undefined) => void | Promise<void>> = []

	/** log & process any unexpected errors */
	const onUnexpectedError = (err: Error | Boom, msg: string) => {
		logger.error({ err }, `unexpected error in '${msg}'`)
	}

	/** await the next incoming message */
	const awaitNextMessage = async <T>(sendMsg?: Uint8Array) => {
		if (!ws.isOpen) {
			throw new Boom('Connection Closed', {
				statusCode: DisconnectReason.connectionClosed
			})
		}

		let onOpen: (data: T) => void
		let onClose: (err: Error) => void

		const result = promiseTimeout<T>(connectTimeoutMs, (resolve, reject) => {
			onOpen = resolve
			onClose = mapWebSocketError(reject)
			ws.on('frame', onOpen)
			ws.on('close', onClose)
			ws.on('error', onClose)
		}).finally(() => {
			ws.off('frame', onOpen)
			ws.off('close', onClose)
			ws.off('error', onClose)
		})

		if (sendMsg) {
			sendRawMessage(sendMsg).catch(onClose!)
		}

		return result
	}

	/** connection handshake */
	const validateConnection = async () => {
		let helloMsg: proto.IHandshakeMessage = {
			clientHello: { ephemeral: ephemeralKeyPair.public }
		}
		helloMsg = proto.HandshakeMessage.fromObject(helloMsg)

		logger.info({ browser, helloMsg }, 'connected to WA')

		const init = proto.HandshakeMessage.encode(helloMsg).finish()

		const result = await awaitNextMessage<Uint8Array>(init)
		const handshake = proto.HandshakeMessage.decode(result)

		logger.trace({ handshake }, 'handshake recv from WA')

		const keyEnc = noise.processHandshake(handshake, creds.noiseKey)

		let node: proto.IClientPayload
		if (!creds.me) {
			node = generateRegistrationNode(creds, config)
			logger.info({ node }, 'not logged in, attempting registration...')
		} else {
			node = generateLoginNode(creds.me.id, config)
			logger.info({ node }, 'logging in...')
		}

		const payloadEnc = noise.encrypt(proto.ClientPayload.encode(node).finish())
		await sendRawMessage(
			proto.HandshakeMessage.encode({
				clientFinish: {
					static: keyEnc,
					payload: payloadEnc
				}
			}).finish()
		)
		await noise.finishInit()
		if (!closed) startKeepAliveRequest()
	}

	const getAvailablePreKeysOnServer = async () => {
		const result = await query({
			tag: 'iq',
			attrs: {
				id: generateMessageTag(),
				xmlns: 'encrypt',
				type: 'get',
				to: S_WHATSAPP_NET
			},
			content: [{ tag: 'count', attrs: {} }]
		})
		const countChild = getBinaryNodeChild(result, 'count')!
		return +countChild.attrs.value!
	}

	// WAWeb has no time throttle here; the server drives uploads via PreKeyLow notifications.
	let uploadPreKeysPromise: Promise<void> | null = null
	const preKeyMutex = makeMutex()

	/** generates and uploads a set of pre-keys to the server */
	const uploadPreKeys = async (count = MIN_PREKEY_COUNT) => {
		if (uploadPreKeysPromise) {
			logger.debug('Pre-key upload already in progress, waiting for completion')
			await uploadPreKeysPromise
			return
		}

		let expired = false
		const deadline = Date.now() + UPLOAD_TIMEOUT
		const assertUploadActive = () => {
			if (expired || Date.now() >= deadline) {
				throw new Boom('Pre-key upload timeout', { statusCode: DisconnectReason.timedOut })
			}

			if (!ws.isOpen) {
				throw new Boom('Connection Closed', { statusCode: DisconnectReason.connectionClosed })
			}
		}

		const uploadLogic = async (): Promise<void> => {
			assertUploadActive()
			const { update, node } = await keys.transaction(
				() => getNextPreKeysNode({ creds, keys }, count),
				creds.me?.id || 'upload-pre-keys'
			)
			assertUploadActive()
			// Publish allocation only after storage commits; upload progress requires a server acknowledgement.
			ev.emit('creds.update', { nextPreKeyId: update.nextPreKeyId })

			for (let retryCount = 0; ; retryCount++) {
				assertUploadActive()
				logger.info({ count, retryCount }, 'uploading pre-keys')
				try {
					const response = await query(node, Math.min(defaultQueryTimeoutMs || UPLOAD_TIMEOUT, deadline - Date.now()))
					assertUploadActive()
					if (!response || response.tag !== 'iq' || response.attrs.type !== 'result') {
						throw new Boom('Pre-key upload was not acknowledged', { statusCode: DisconnectReason.timedOut })
					}

					ev.emit('creds.update', {
						firstUnuploadedPreKeyId: Math.max(creds.firstUnuploadedPreKeyId, update.firstUnuploadedPreKeyId!)
					})
					logger.info({ count }, 'uploaded pre-keys successfully')
					return
				} catch (err) {
					logger.error({ err, count }, 'Failed to upload pre-keys to server')
					assertUploadActive()
					if (retryCount >= 3) throw err
					await delay(Math.min(1000 * Math.pow(2, retryCount), 10000))
				}
			}
		}

		let timeout: ReturnType<typeof setTimeout> | undefined
		uploadPreKeysPromise = Promise.race([
			preKeyMutex.mutex(uploadLogic),
			new Promise<void>((_, reject) => {
				timeout = setTimeout(() => {
					expired = true
					reject(new Boom('Pre-key upload timeout', { statusCode: DisconnectReason.timedOut }))
				}, UPLOAD_TIMEOUT)
			})
		])

		try {
			await uploadPreKeysPromise
		} finally {
			clearTimeout(timeout)
			uploadPreKeysPromise = null
		}
	}

	const verifyCurrentPreKeyExists = async () => {
		const currentPreKeyId = creds.nextPreKeyId - 1
		if (currentPreKeyId <= 0) {
			return { exists: false, currentPreKeyId: 0 }
		}

		const preKeys = await keys.get('pre-key', [currentPreKeyId.toString()])
		const exists = !!preKeys[currentPreKeyId.toString()]

		return { exists, currentPreKeyId }
	}

	const uploadPreKeysToServerIfRequired = async () => {
		try {
			let count = 0
			const preKeyCount = await getAvailablePreKeysOnServer()
			if (preKeyCount === 0) count = INITIAL_PREKEY_COUNT
			else count = MIN_PREKEY_COUNT
			const { exists: currentPreKeyExists, currentPreKeyId } = await verifyCurrentPreKeyExists()

			logger.info(`${preKeyCount} pre-keys found on server`)
			logger.info(`Current prekey ID: ${currentPreKeyId}, exists in storage: ${currentPreKeyExists}`)

			const lowServerCount = preKeyCount <= count
			const missingCurrentPreKey = !currentPreKeyExists && currentPreKeyId > 0

			const shouldUpload = lowServerCount || missingCurrentPreKey

			if (shouldUpload) {
				const reasons = []
				if (lowServerCount) reasons.push(`server count low (${preKeyCount})`)
				if (missingCurrentPreKey) reasons.push(`current prekey ${currentPreKeyId} missing from storage`)

				logger.info(`Uploading PreKeys due to: ${reasons.join(', ')}`)
				await uploadPreKeys(count)
			} else {
				logger.info(`PreKey validation passed - Server: ${preKeyCount}, Current prekey ${currentPreKeyId} exists`)
			}
		} catch (error) {
			logger.error({ error }, 'Failed to check/upload pre-keys during initialization')
			// Don't throw - allow connection to continue even if pre-key check fails
		}
	}

	const logListenerError = (err: unknown, event: string | symbol) => {
		logger.error({ err, event: String(event) }, 'error in handling received frame')
	}

	ws.onListenerError = logListenerError

	/**
	 * Emits one event for a frame. A listener that throws is logged, so it can't stop
	 * the frame from reaching the other events, or take down the process.
	 * Rejections from async listeners are logged through ws.onListenerError.
	 */
	const emitFrameEvent = (event: string, frame: Uint8Array | BinaryNode) => {
		try {
			return ws.emit(event, frame)
		} catch (err) {
			logListenerError(err, event)
			return true
		}
	}

	const handleFrame = (frame: Uint8Array | BinaryNode) => {
		// reset ping timeout
		lastDateRecv = new Date()

		if (!(frame instanceof Uint8Array)) {
			noteOfflineStanza(frame)
		}

		let anyTriggered = false

		anyTriggered = emitFrameEvent('frame', frame)
		// if it's a binary node
		if (!(frame instanceof Uint8Array)) {
			const msgId = frame.attrs.id

			if (logger.level === 'trace') {
				logger.trace({ xml: binaryNodeToString(frame), msg: 'recv xml' })
			}

			/* Check if this is a response to a message we sent */
			anyTriggered = emitFrameEvent(`${DEF_TAG_PREFIX}${msgId}`, frame) || anyTriggered
			/* Check if this is a response to a message we are expecting */
			const l0 = frame.tag
			const l1 = frame.attrs || {}
			const l2 = Array.isArray(frame.content) ? frame.content[0]?.tag : ''

			for (const key of Object.keys(l1)) {
				anyTriggered = emitFrameEvent(`${DEF_CALLBACK_PREFIX}${l0},${key}:${l1[key]},${l2}`, frame) || anyTriggered
				anyTriggered = emitFrameEvent(`${DEF_CALLBACK_PREFIX}${l0},${key}:${l1[key]}`, frame) || anyTriggered
				anyTriggered = emitFrameEvent(`${DEF_CALLBACK_PREFIX}${l0},${key}`, frame) || anyTriggered
			}

			anyTriggered = emitFrameEvent(`${DEF_CALLBACK_PREFIX}${l0},,${l2}`, frame) || anyTriggered
			anyTriggered = emitFrameEvent(`${DEF_CALLBACK_PREFIX}${l0}`, frame) || anyTriggered

			if (!anyTriggered && logger.level === 'debug') {
				logger.debug({ unhandled: true, msgId, fromMe: false, frame }, 'communication recv')
			}
		}
	}

	const onMessageReceived = async (data: Buffer) => {
		arrivals++
		try {
			await noise.decodeFrame(data, frame => {
				// A listener that throws on one malformed stanza must not take down the process
				// (this promise has no other handler) or drop the other frames in this chunk.
				try {
					handleFrame(frame)
				} catch (err) {
					logger.error(
						{ err, tag: frame instanceof Uint8Array ? undefined : frame.tag },
						'error in handling received frame'
					)
				}
			})
		} catch (err) {
			// the encrypted stream can't be read past this point
			logger.error({ err }, 'error in decoding frame')
			void end(err instanceof Error ? err : new Boom('error in decoding frame'))
		}
	}

	const end = async (error: Error | undefined) => {
		if (closed) {
			logger.trace({ trace: error?.stack }, 'connection already closed')
			return
		}

		closed = true
		mediaConn = undefined
		logger.info({ trace: error?.stack }, error ? 'connection errored' : 'connection closed')

		stopKeepAlive()
		clearTimeout(qrTimer)
		renderCurrentPairingQR = undefined
		stopOfflineCatchUp()

		ws.removeAllListeners('close')
		ws.removeAllListeners('open')
		ws.removeAllListeners('message')

		signalRepository.close?.()

		if (!ws.isClosed && !ws.isClosing) {
			try {
				await ws.close()
			} catch {}
		}

		for (const handler of socketEndHandlers) {
			try {
				await handler(error)
			} catch (err) {
				logger.error({ err }, 'error in socket end handler')
			}
		}

		// Already acknowledged events cannot be recovered on a reconnect.
		didStartBuffer = false
		try {
			ev.flush()
		} catch (err) {
			logger.error({ err }, 'error in releasing buffered events')
		}

		ev.emit('connection.update', {
			connection: 'close',
			lastDisconnect: {
				error,
				date: new Date()
			}
		})
		ev.removeAllListeners('connection.update')
		ev.destroy()
	}

	const waitForSocketOpen = async () => {
		if (ws.isOpen) {
			return
		}

		if (ws.isClosed || ws.isClosing) {
			throw new Boom('Connection Closed', { statusCode: DisconnectReason.connectionClosed })
		}

		let onOpen: () => void
		let onClose: (err: Error) => void
		await new Promise((resolve, reject) => {
			onOpen = () => resolve(undefined)
			onClose = mapWebSocketError(reject)
			ws.on('open', onOpen)
			ws.on('close', onClose)
			ws.on('error', onClose)
		}).finally(() => {
			ws.off('open', onOpen)
			ws.off('close', onClose)
			ws.off('error', onClose)
		})
	}

	const stopKeepAlive = () => {
		keepAliveGeneration += 1
		clearInterval(keepAliveReq)
		for (const pending of pendingPings) pending.abort()
		pendingPings.clear()
		stopWatchingPauses?.()
		stopWatchingPauses = undefined
	}

	const endLostConnection = () =>
		void end(new Boom('Connection was lost', { statusCode: DisconnectReason.connectionLost }))

	/** Any reply shows the connection works, even an error one, so this doesn't use query() */
	const sendPing = (timeoutMs: number, controller = new AbortController()) => {
		const id = generateMessageTag()
		pendingPings.add(controller)
		const answer = waitForMessageInternal(id, timeoutMs, controller.signal).finally(() =>
			pendingPings.delete(controller)
		)
		const send = async () =>
			sendNode({
				tag: 'iq',
				attrs: { id, to: S_WHATSAPP_NET, type: 'get', xmlns: 'w:p' },
				content: [{ tag: 'ping', attrs: {} }]
			})
		return { answer, written: send() }
	}

	const isTimeout = (err: unknown) => err instanceof Boom && err.output.statusCode === DisconnectReason.timedOut

	/**
	 * Timers run before what arrived in a pause is read, so a connection can look lost after one although it works. This
	 * reads that first, and then ends the connection only if the server doesn't react to a new ping
	 */
	const checkAfterPause = () => {
		clearInterval(keepAliveReq)
		const generation = ++keepAliveGeneration
		const isCurrent = () => generation === keepAliveGeneration && !closed
		// all sockets of a process can get here at once
		keepAliveReq = setTimeout(() => {
			const arrivalsBefore = arrivals
			let seconds = 0
			const isLost = () => {
				const isSilent = arrivals === arrivalsBefore
				return seconds >= SILENT_SECONDS_AFTER_PAUSE + (isSilent ? 0 : keepAliveIntervalMs / 1_000)
			}

			// counts runs, not time: a further pause is one run however long it is
			keepAliveReq = setInterval(() => {
				seconds++
				if (!isLost()) return
				// what arrived since the last run is read before this decides
				setImmediate(() =>
					setTimeout(() => {
						if (isCurrent() && isLost()) endLostConnection()
					}, 1)
				)
			}, 1_000)
			const { answer, written } = sendPing(0)
			answer.then(
				() => {
					if (isCurrent()) startKeepAliveRequest()
				},
				() => {}
			)
			written.catch(err => {
				if (!isTimeout(err) && isCurrent()) endLostConnection()
			})
		}, Math.random() * 1_000)
	}

	const startKeepAliveRequest = () => {
		clearInterval(keepAliveReq)
		const generation = ++keepAliveGeneration
		stopWatchingPauses ??= watchPauses()
		keepAliveReq = setInterval(() => {
			if (!lastDateRecv) {
				lastDateRecv = new Date()
			}

			const diff = Date.now() - lastDateRecv.getTime()
			/*
				check if it's been a suspicious amount of time since the server responded with our last seen
				it could be that the network is down
			*/
			if (diff > keepAliveIntervalMs + 5000) {
				if (hasPausedSince(lastDateRecv.getTime())) checkAfterPause()
				else endLostConnection()
			} else if (ws.isOpen) {
				// if its all good, send a keep alive request
				const sentAt = Date.now()
				const controller = new AbortController()
				const { answer, written } = sendPing(keepAliveIntervalMs + 5000, controller)
				Promise.all([answer, written]).catch(err => {
					controller.abort()
					if (generation !== keepAliveGeneration || closed) return
					if (isTimeout(err) && hasPausedSince(sentAt)) return checkAfterPause()
					logger.error({ trace: err.stack }, 'error in sending keep alive')
					endLostConnection()
				})
			} else {
				logger.warn('keep alive called when WS not open')
			}
		}, keepAliveIntervalMs)
	}

	/** i have no idea why this exists. pls enlighten me */
	const sendPassiveIq = (tag: 'passive' | 'active') =>
		query({
			tag: 'iq',
			attrs: {
				to: S_WHATSAPP_NET,
				xmlns: 'passive',
				type: 'set'
			},
			content: [{ tag, attrs: {} }]
		})

	/** logout & invalidate connection */
	const logout = async (msg?: string) => {
		const jid = authState.creds.me?.id
		if (jid) {
			await sendNode({
				tag: 'iq',
				attrs: {
					to: S_WHATSAPP_NET,
					type: 'set',
					id: generateMessageTag(),
					xmlns: 'md'
				},
				content: [
					{
						tag: 'remove-companion-device',
						attrs: {
							jid,
							reason: 'user_initiated'
						}
					}
				]
			})
		}

		void end(new Boom(msg || 'Intentional Logout', { statusCode: DisconnectReason.loggedOut }))
	}

	const requestPairingCode = async (phoneNumber: string, customPairingCode?: string): Promise<string> => {
		const pairingCode = customPairingCode ?? bytesToCrockford(randomBytes(5))

		if (customPairingCode && customPairingCode?.length !== 8) {
			throw new Error('Custom pairing code must be exactly 8 chars')
		}

		const previous = { me: authState.creds.me, pairingCode: authState.creds.pairingCode }
		const me = {
			id: jidEncode(phoneNumber, 's.whatsapp.net'),
			name: '~'
		}
		authState.creds.pairingCode = pairingCode
		authState.creds.me = me
		ev.emit('creds.update', authState.creds)
		// companion_hello is an RPC in WA Web (WASmaxMdCompanionHelloRPC): wait for the reply,
		// so a refused request (bad-request, rate-overlimit, ...) rejects instead of returning a code that can never link
		try {
			const response: BinaryNode | undefined = await sendCompanionHello(me.id, pairingCode)
			if (!response || response.tag !== 'iq' || response.attrs.type !== 'result') {
				throw new Boom('Pairing code request was not acknowledged', { statusCode: DisconnectReason.timedOut })
			}
		} catch (error) {
			// without this, the next connection would see creds.me and log in with credentials that were never registered.
			// Leave the creds alone if a later call has replaced them.
			if (authState.creds.pairingCode === pairingCode && authState.creds.me === me) {
				authState.creds.pairingCode = previous.pairingCode
				authState.creds.me = previous.me
				ev.emit('creds.update', authState.creds)
			}

			throw error
		}

		return pairingCode
	}

	const sendCompanionHello = async (jid: string, pairingCode: string) =>
		query({
			tag: 'iq',
			attrs: {
				to: S_WHATSAPP_NET,
				type: 'set',
				id: generateMessageTag(),
				xmlns: 'md'
			},
			content: [
				{
					tag: 'link_code_companion_reg',
					attrs: {
						jid,
						stage: 'companion_hello',

						should_show_push_notification: 'true'
					},
					content: [
						{
							tag: 'link_code_pairing_wrapped_companion_ephemeral_pub',
							attrs: {},
							content: await generatePairingKey(pairingCode)
						},
						{
							tag: 'companion_server_auth_key_pub',
							attrs: {},
							content: authState.creds.noiseKey.public
						},
						{
							tag: 'companion_platform_id',
							attrs: {},
							content: getCompanionPlatformId(browser)
						},
						{
							tag: 'companion_platform_display',
							attrs: {},
							content: `${browser[1]} (${browser[0]})`
						},
						{
							tag: 'link_code_pairing_nonce',
							attrs: {},
							content: '0'
						}
					]
				}
			]
		})

	async function generatePairingKey(pairingCode: string) {
		const salt = randomBytes(32)
		const randomIv = randomBytes(16)
		const key = await derivePairingCodeKey(pairingCode, salt)
		const ciphered = aesEncryptCTR(authState.creds.pairingEphemeralKeyPair.public, key, randomIv)
		return Buffer.concat([salt, randomIv, ciphered])
	}

	const sendWAMBuffer = (wamBuffer: Buffer) => {
		return query({
			tag: 'iq',
			attrs: {
				to: S_WHATSAPP_NET,
				id: generateMessageTag(),
				xmlns: 'w:stats'
			},
			content: [
				{
					tag: 'add',
					attrs: { t: Math.round(Date.now() / 1000) + '' },
					content: wamBuffer
				}
			]
		})
	}

	ws.on('message', onMessageReceived)

	ws.on('open', async () => {
		try {
			await validateConnection()
		} catch (err: any) {
			logger.error({ err }, 'error in validating connection')
			void end(err)
		}
	})
	ws.on('error', mapWebSocketError(end))
	ws.on('close', () => void end(new Boom('Connection Terminated', { statusCode: DisconnectReason.connectionClosed })))
	// the server terminated the connection
	ws.on(
		'CB:xmlstreamend',
		() => void end(new Boom('Connection Terminated by Server', { statusCode: DisconnectReason.connectionClosed }))
	)
	// Answer server-initiated pings (WAWebHandleStanzaCommon / WASmaxPingsServerPingRPC).
	// Unanswered server pings cause <stream:error><ping/></stream:error> kicks.
	ws.on('CB:iq,xmlns:urn:xmpp:ping', async (stanza: BinaryNode) => {
		if (stanza.attrs.type !== 'get') {
			return
		}

		await sendNode({
			tag: 'iq',
			attrs: {
				to: stanza.attrs.from || S_WHATSAPP_NET,
				type: 'result',
				id: stanza.attrs.id || generateMessageTag()
			}
		}).catch(err => {
			logger.warn({ err, id: stanza.attrs.id }, 'failed to reply to server ping')
		})
	})
	// QR gen
	ws.on('CB:iq,type:set,pair-device', async (stanza: BinaryNode) => {
		const iq: BinaryNode = {
			tag: 'iq',
			attrs: {
				to: S_WHATSAPP_NET,
				type: 'result',
				id: stanza.attrs.id!
			}
		}
		await sendNode(iq)

		const pairDeviceNode = getBinaryNodeChild(stanza, 'pair-device')
		const refNodes = getBinaryNodeChildren(pairDeviceNode, 'ref')
		const noiseKeyB64 = Buffer.from(creds.noiseKey.public).toString('base64')
		const identityKeyB64 = Buffer.from(creds.signedIdentityKey.public).toString('base64')
		clearTimeout(qrTimer)

		let qrMs = qrTimeout || 60_000 // time to let a QR live
		const genPairQR = () => {
			if (!ws.isOpen) {
				return
			}

			const refNode = refNodes.shift()
			if (!refNode) {
				void end(new Boom('QR refs attempts ended', { statusCode: DisconnectReason.timedOut }))
				return
			}

			const ref = (refNode.content as Buffer).toString('utf-8')
			renderCurrentPairingQR = () => {
				const qr = buildPairingQRData(ref, noiseKeyB64, identityKeyB64, creds.advSecretKey, browser)
				ev.emit('connection.update', { qr })
			}

			renderCurrentPairingQR()

			qrTimer = setTimeout(genPairQR, qrMs)
			qrMs = qrTimeout || 20_000 // shorter subsequent qrs
		}

		genPairQR()
	})

	ws.on('CB:notification,type:companion_reg_refresh', (node: BinaryNode) => {
		if (creds.me || closed) {
			return
		}

		if (!getBinaryNodeChild(node, 'companion_reg_refresh') && !getBinaryNodeChild(node, 'pair-device-rotate-qr')) {
			logger.warn({ id: node.attrs.id }, 'ignoring companion registration refresh without a recognized child')
			return
		}

		creds.advSecretKey = randomBytes(32).toString('base64')
		ev.emit('creds.update', { advSecretKey: creds.advSecretKey })
		// The active reference remains valid until its existing timer expires.
		renderCurrentPairingQR?.()
	})

	// device paired for the first time
	// if device pairs successfully, the server asks to restart the connection
	ws.on('CB:iq,,pair-success', async (stanza: BinaryNode) => {
		logger.debug('pair success recv')
		clearTimeout(qrTimer)
		renderCurrentPairingQR = undefined
		try {
			updateServerTimeOffset(stanza)
			const { reply, creds: updatedCreds } = configureSuccessfulPairing(stanza, creds)

			logger.info(
				{ me: updatedCreds.me, platform: updatedCreds.platform },
				'pairing configured successfully, expect to restart the connection...'
			)

			ev.emit('creds.update', updatedCreds)
			ev.emit('connection.update', { isNewLogin: true, qr: undefined })

			await sendNode(reply)
			void sendUnifiedSession()
		} catch (error: any) {
			logger.info({ trace: error.stack }, 'error in pairing')
			void end(error)
		}
	})
	// login complete
	ws.on('CB:success', async (node: BinaryNode) => {
		try {
			updateServerTimeOffset(node)
			await uploadPreKeysToServerIfRequired()
			await sendPassiveIq('active')

			// After successful login, validate our key-bundle against server
			try {
				await digestKeyBundle()
			} catch (e) {
				logger.warn({ e }, 'failed to run digest after login')
			}

			try {
				await refreshMediaConn()
			} catch (err) {
				logger.warn({ err }, 'failed to pre-fetch media_conn on socket open')
			}
		} catch (err) {
			logger.warn({ err }, 'failed to send initial passive iq')
		}

		logger.info('opened connection to WA')
		clearTimeout(qrTimer) // will never happen in all likelyhood -- but just in case WA sends success on first try

		ev.emit('creds.update', { me: { ...authState.creds.me!, lid: node.attrs.lid } })

		ev.emit('connection.update', { connection: 'open' })
		void sendUnifiedSession()

		if (node.attrs.lid && authState.creds.me?.id) {
			const myLID = node.attrs.lid
			process.nextTick(async () => {
				try {
					const myPN = authState.creds.me!.id

					// Store our own LID-PN mapping
					await signalRepository.lidMapping.storeLIDPNMappings([{ lid: myLID, pn: myPN }])

					// Create device list for our own user (needed for bulk migration)
					const { user, device } = jidDecode(myPN)!
					await authState.keys.set({
						'device-list': {
							[user]: [device?.toString() || '0']
						}
					})

					// migrate our own session
					await signalRepository.migrateSession(myPN, myLID)

					logger.info({ myPN, myLID }, 'Own LID session created successfully')
				} catch (error) {
					logger.error({ error, lid: myLID }, 'Failed to create own LID session')
				}
			})
		}
	})

	ws.on('CB:stream:error', (node: BinaryNode) => {
		const [reasonNode] = getAllBinaryNodeChildren(node)
		logger.error({ reasonNode, fullErrorNode: node }, 'stream errored out')

		const { reason, statusCode } = getErrorCodeFromStreamError(node)

		void end(new Boom(`Stream Errored (${reason})`, { statusCode, data: reasonNode || node }))
	})
	// stream fail, possible logout
	ws.on('CB:failure', (node: BinaryNode) => {
		const reason = +(node.attrs.reason || 500)
		void end(new Boom('Connection Failure', { statusCode: reason, data: node.attrs }))
	})

	ws.on('CB:ib,,downgrade_webclient', () => {
		void end(new Boom('Multi-device beta not joined', { statusCode: DisconnectReason.multideviceMismatch }))
	})

	/**
	 * The server delivers the offline catch-up one batch per offline_batch request and
	 * holds the rest, live stanzas included, until asked again. WA Web
	 * (WAWebOfflineHandler) asks for the next batch as soon as the previous one
	 * has arrived, so keep asking until the offline end marker comes.
	 */
	const requestOfflineBatch = async () => {
		offlineStanzasSinceRequest = 0
		try {
			await sendNode({
				tag: 'ib',
				attrs: {},
				content: [{ tag: 'offline_batch', attrs: { count: OFFLINE_BATCH_SIZE.toString() } }]
			})
		} catch (error) {
			logger.warn({ error }, 'failed to request offline batch')
			// the server holds everything after the current batch until it is asked again,
			// so a lost request would stall the catch-up while the socket stays open
			if (offlineCatchUpActive && !closed && ws.isOpen) {
				clearTimeout(offlineBatchTimer)
				offlineBatchTimer = setTimeout(() => {
					offlineBatchTimer = undefined
					if (offlineCatchUpActive && !closed) {
						void requestOfflineBatch()
					}
				}, OFFLINE_BATCH_DEBOUNCE_MS)
			}
		}
	}

	const stopOfflineCatchUp = () => {
		offlineCatchUpActive = false
		offlineStanzasSinceRequest = 0
		clearTimeout(offlineBatchTimer)
		offlineBatchTimer = undefined
	}

	/** counts a stanza of the offline catch-up and asks for the next batch once the current one stops arriving */
	const noteOfflineStanza = (frame: BinaryNode) => {
		if (!offlineCatchUpActive || frame.attrs?.offline === undefined) {
			return
		}

		offlineStanzasSinceRequest += 1
		clearTimeout(offlineBatchTimer)
		offlineBatchTimer = setTimeout(() => {
			offlineBatchTimer = undefined
			if (closed || !offlineCatchUpActive || !offlineStanzasSinceRequest) {
				return
			}

			logger.debug({ received: offlineStanzasSinceRequest }, 'requesting next offline batch')
			void requestOfflineBatch()
		}, OFFLINE_BATCH_DEBOUNCE_MS)
	}

	ws.on('CB:ib,,offline_preview', async (node: BinaryNode) => {
		logger.info('offline preview received', JSON.stringify(node))
		stopOfflineCatchUp()
		offlineCatchUpActive = true
		await requestOfflineBatch()
	})

	ws.on('CB:ib,,edge_routing', (node: BinaryNode) => {
		const edgeRoutingNode = getBinaryNodeChild(node, 'edge_routing')
		const routingInfo = getBinaryNodeChild(edgeRoutingNode, 'routing_info')
		if (routingInfo?.content) {
			authState.creds.routingInfo = Buffer.from(routingInfo?.content as Uint8Array)
			ev.emit('creds.update', authState.creds)
		}
	})

	let didStartBuffer = false
	process.nextTick(() => {
		if (creds.me?.id) {
			// start buffering important events
			// if we're logged in
			ev.buffer()
			didStartBuffer = true
		}

		ev.emit('connection.update', { connection: 'connecting', receivedPendingNotifications: false, qr: undefined })
	})

	// called when all offline notifs are handled
	ws.on('CB:ib,,offline', (node: BinaryNode) => {
		stopOfflineCatchUp()
		const child = getBinaryNodeChild(node, 'offline')
		const offlineNotifs = +(child?.attrs.count || 0)

		logger.info(`handled ${offlineNotifs} offline messages/notifications`)
		if (didStartBuffer) {
			didStartBuffer = false
			ev.flush()
			logger.trace('flushed events for initial buffer')
		}

		ev.emit('connection.update', { receivedPendingNotifications: true })
	})

	// update credentials when required
	ev.on('creds.update', update => {
		const name = update.me?.name
		// if name has just been received
		if (creds.me?.name !== name) {
			logger.debug({ name }, 'updated pushName')
			sendNode({
				tag: 'presence',
				attrs: { name: name! }
			}).catch(err => {
				logger.warn({ trace: err.stack }, 'error in sending presence update on name change')
			})
		}

		Object.assign(creds, update)
	})

	const updateServerTimeOffset = ({ attrs }: BinaryNode) => {
		const tValue = attrs?.t
		if (!tValue) {
			return
		}

		const parsed = Number(tValue)
		if (Number.isNaN(parsed) || parsed <= 0) {
			return
		}

		const localMs = Date.now()
		serverTimeOffsetMs = parsed * 1000 - localMs
		logger.debug({ offset: serverTimeOffsetMs }, 'calculated server time offset')
	}

	const getUnifiedSessionId = () => {
		const offsetMs = 3 * TimeMs.Day
		const now = Date.now() + serverTimeOffsetMs
		const id = (now + offsetMs) % TimeMs.Week
		return id.toString()
	}

	const sendUnifiedSession = async () => {
		if (!ws.isOpen) {
			return
		}

		const node = {
			tag: 'ib',
			attrs: {},
			content: [
				{
					tag: 'unified_session',
					attrs: {
						id: getUnifiedSessionId()
					}
				}
			]
		}

		try {
			await sendNode(node)
		} catch (error) {
			logger.debug({ error }, 'failed to send unified_session telemetry')
		}
	}

	const registerSocketEndHandler = (handler: (error: Error | undefined) => void | Promise<void>) => {
		socketEndHandlers.push(handler)
	}

	/**
	 * Fetches your account's standing when it comes to restrictions.
	 * @returns Returns the state of the restrictions.
	 */
	const fetchAccountReachoutTimelock = async () => {
		const queryResult = await executeWMexQuery<{
			is_active?: boolean
			time_enforcement_ends?: string
			enforcement_type: ReachoutTimelockEnforcementType
		}>({}, QueryIds.REACHOUT_TIMELOCK, XWAPaths.xwa2_fetch_account_reachout_timelock, query, generateMessageTag)
		const result: ReachoutTimelockState = {
			isActive: !!queryResult?.is_active,
			timeEnforcementEnds:
				queryResult?.time_enforcement_ends && queryResult?.time_enforcement_ends !== '0'
					? new Date(parseInt(queryResult.time_enforcement_ends, 10) * 1000)
					: undefined,
			enforcementType: queryResult?.enforcement_type ?? ReachoutTimelockEnforcementType.DEFAULT
		}
		ev.emit('connection.update', { reachoutTimeLock: result })
		return result
	}

	/**
	 * Fetches your account's new chat limits.
	 * @returns Returns the quota and the usage.
	 */
	const fetchNewChatMessageCap = async () => {
		return executeWMexQuery<NewChatMessageCapInfo>(
			{ input: { type: 'INDIVIDUAL_NEW_CHAT_MSG' } },
			QueryIds.MESSAGE_CAPPING_INFO,
			XWAPaths.xwa2_message_capping_info,
			query,
			generateMessageTag
		)
	}

	return {
		type: 'md' as 'md',
		ws,
		ev,
		authState: { creds, keys },
		signalRepository,
		get user() {
			return authState.creds.me
		},
		generateMessageTag,
		query,
		waitForMessage,
		waitForSocketOpen,
		sendRawMessage,
		sendNode,
		logout,
		end,
		registerSocketEndHandler,
		onUnexpectedError,
		preKeyMutex,
		uploadPreKeys,
		uploadPreKeysToServerIfRequired,
		digestKeyBundle,
		rotateSignedPreKey,
		refreshMediaConn,
		getMediaHost,
		requestPairingCode,
		updateServerTimeOffset,
		sendUnifiedSession,
		wamBuffer: publicWAMBuffer,
		/** Waits for the connection to WA to reach a state */
		waitForConnectionUpdate: bindWaitForConnectionUpdate(ev),
		sendWAMBuffer,
		executeUSyncQuery,
		onWhatsApp,
		fetchAccountReachoutTimelock,
		fetchNewChatMessageCap
	}
}

/**
 * map the websocket error to the right type
 * so it can be retried by the caller
 * */
function mapWebSocketError(handler: (err: Error) => void) {
	return (error: Error) => {
		handler(new Boom(`WebSocket Error (${error?.message})`, { statusCode: getCodeFromWSError(error), data: error }))
	}
}
