class_name PhoenixSocket extends Node

signal opened(params: Dictionary)
signal error(data: Dictionary)
signal closed()
signal connecting(is_connecting)

enum SocketStates {CONECTED, CONNECTING}

const DEFAULT_TIMEOUT_MS: int = 10000
const DEFAULT_HEARTBEAT_INTERVAL_MS: int = 30000
const DEFAULT_BASE_ENDPOINT: String = "ws://localhost:4000/socket"
const DEFAULT_RECONNECT_AFTER_MS: Array[int] = [1000, 2000, 5000, 10000]

const TRANSPORT: String = "websocket"
const TOPIC_PHOENIX: String = "phoenix"
const EVENT_HEARTBEAT: String = "heartbeat"
const EMPTY_REF: String = "-1"
const WRITE_MODE: WebSocketPeer.WriteMode = WebSocketPeer.WRITE_MODE_TEXT

const STATUS = {
	OK = "OK",
	ERROR = "ERROR",
	TIMEOUT = "TIMEOUT"
}

# TODO: refactor as SocketStates, just like ChannelStates
@export var is_connected: bool = false : get = get_is_connected
@export var is_connecting: bool = false : get = get_is_connecting

var _socket: WebSocketPeer = WebSocketPeer.new()
var _channels: Array = []
var _settings: Dictionary = {}: get = get_settings
var _is_https: bool = false
var _endpoint_url: String = ""
var _last_status: int = -1
var _connected_at: int = -1
var _last_connected_at: int = -1
var _requested_disconnect: int = false
var _last_close_reason: Dictionary = {}

var _last_heartbeat_at: int = 0
var _pending_heartbeat_ref: String = EMPTY_REF

var _last_reconnect_try_at: int = -1
var _should_reconnect: bool = false
var _reconnect_after_pos: int = 0

# Events / Messages
var _ref: int = 0

# ------------------------------------------------------------------------------
# Build-in methods
# ------------------------------------------------------------------------------

func _init(endpoint: String, opts: Dictionary = {}) -> void:
	_settings = {
		'heartbeat_interval' = PhoenixUtils.get_key_or_default(opts, 'heartbeat_interval', DEFAULT_HEARTBEAT_INTERVAL_MS),
		'timeout' = PhoenixUtils.get_key_or_default(opts, 'timeout', DEFAULT_TIMEOUT_MS),
		'reconnect_after' = PhoenixUtils.get_key_or_default(opts, 'reconnect_after', DEFAULT_RECONNECT_AFTER_MS),
		'params' = PhoenixUtils.get_key_or_default(opts, 'params', {}),
		'tls_options' = PhoenixUtils.get_key_or_default(opts, 'tls_options', null)
	}
	set_endpoint(endpoint)

func _ready() -> void:
	self.set_process(true)

func _process(_delta) -> void:
	var status = _socket.get_ready_state()
	if status != _last_status:
		if status == WebSocketPeer.STATE_CLOSED:
			var code = _socket.get_close_code()
			var reason = _socket.get_close_reason()
			_last_close_reason = {
				message = "WebSocket closed with code: %d, reason %s. Clean: %s" % [code, reason, code != -1]
			}
			_on_socket_closed()
			is_connected = false
			_last_connected_at = _connected_at
			_connected_at = -1
		
		if status == WebSocketPeer.STATE_CONNECTING:
			connecting.emit(true)
			is_connecting = true
		else:
			if is_connecting: connecting.emit(false)
			is_connecting = false
	
	if status == WebSocketPeer.STATE_OPEN:
		if _last_status == WebSocketPeer.STATE_CONNECTING:
			_on_socket_connected()
		
		var current_ticks = Time.get_ticks_msec()
		if (current_ticks - _last_heartbeat_at >= _settings.heartbeat_interval) and (current_ticks - _connected_at >= _settings.heartbeat_interval):
			_heartbeat(current_ticks)
		
		while _socket.get_available_packet_count():
			var packet = _socket.get_packet()
			_on_socket_data_received(packet)
	
	_last_status = status
	if status == WebSocketPeer.STATE_CLOSED: 
		_retry_reconnect(Time.get_ticks_msec())
		return
	
	_socket.poll()

func _enter_tree() -> void:
	self.get_tree().node_removed.connect(_on_node_removed)
	
func _exit_tree() -> void:
	var payload = {'message' = "Exit tree"}
	_close(true, payload)
	closed.emit(payload)

# ------------------------------------------------------------------------------
# Public methods
# ------------------------------------------------------------------------------

func connect_socket() -> void:
	if is_connected: return
	
	_endpoint_url = PhoenixUtils.add_url_params(_settings.endpoint, _settings.params)
	if _settings.tls_options: _socket.connect_to_url(_endpoint_url, _settings.tls_options)
	else: _socket.connect_to_url(_endpoint_url)

func disconnect_socket() -> void:
	_close(true, {'message' = "Disconnect requested"})

func get_is_connected() -> bool:
	return is_connected

func get_is_connecting() -> bool:
	return is_connecting

func get_settings() -> Dictionary:
	return _settings

func set_endpoint(endpoint: String) -> void:
	_settings.endpoint = PhoenixUtils.add_trailing_slash(endpoint if endpoint else DEFAULT_BASE_ENDPOINT) + TRANSPORT
	_is_https = _settings.endpoint.begins_with("wss")

func set_params(params: Dictionary = {}) -> void:
	_settings.params = params

func can_push(_event: String) -> bool:
	return is_connected

func channel(topic: String, params: Dictionary = {}, presence = null) -> PhoenixChannel:
	var channel : PhoenixChannel = PhoenixChannel.new(self, topic, params, presence)
	_channels.push_back(channel)
	
	self.add_child(channel)
	return channel

func compose_message(event: String, payload: Dictionary = {}, topic: String = TOPIC_PHOENIX, ref: String = "", join_ref: String = PhoenixMessage.GLOBAL_JOIN_REF) -> PhoenixMessage:
	if event == EVENT_HEARTBEAT: join_ref = PhoenixMessage.GLOBAL_JOIN_REF
	
	ref = ref if ref != "" else make_ref()
	topic = topic if topic else TOPIC_PHOENIX
	
	return PhoenixMessage.new(topic, event, ref, join_ref, payload)

func push(message: PhoenixMessage) -> void:
	var dict = message.to_dictionary()
	if can_push(dict.event): _socket.send_text(JSON.new().stringify(dict))

func make_ref() -> String:
	_ref = _ref + 1
	return str(_ref)

# ------------------------------------------------------------------------------
# Private methods
# ------------------------------------------------------------------------------

func _on_node_removed(node: Node) -> void:
	var channel = node as PhoenixChannel
	if channel: _find_and_remove_channel(channel)

func _close(requested: bool = false, reason: Dictionary = {}) -> void:
	if not is_connected:
		return
	
	_last_close_reason = reason
	_requested_disconnect = requested
	_socket.close()

func _reset_reconnection() -> void:
	_last_reconnect_try_at = -1
	_should_reconnect = false
	_reconnect_after_pos = 0

func _retry_reconnect(current_time: int) -> void:
	if _should_reconnect:
		# Just started the reconnection timer, set time as now, so the
		# first _reconnect_after_pos amount will be subtracted from now
		if _last_reconnect_try_at == -1:
			_last_reconnect_try_at = current_time
		else:
			var reconnect_after = _settings.reconnect_after[_reconnect_after_pos]
			if current_time - _last_reconnect_try_at >= reconnect_after:
				_last_reconnect_try_at = current_time
				# Move to the next reconnect time (or keep the last one)
				if _reconnect_after_pos < reconnect_after - 1 and _reconnect_after_pos < _settings.reconnect_after.size() - 1: 
					_reconnect_after_pos += 1
				connect_socket()

func _heartbeat(time: int) -> void:
	if get_is_connected():
		# There is still a pending heartbeat, which means it timed out
		if _pending_heartbeat_ref != EMPTY_REF:
			_close(false, {message = "heartbeat timeout"})
		else:
			_pending_heartbeat_ref = make_ref()
			push(compose_message(EVENT_HEARTBEAT, {}, TOPIC_PHOENIX, _pending_heartbeat_ref))
			_last_heartbeat_at = time

func _find_and_remove_channel(channel : PhoenixChannel) -> void:
	var pos = _channels.find(channel)
	if pos != -1:
		_channels.remove_at(pos)

func _on_socket_connected() -> void:
	_connected_at = Time.get_ticks_msec()
	_last_close_reason = {}
	_pending_heartbeat_ref = EMPTY_REF
	_last_heartbeat_at = 0
	_requested_disconnect = false
	_reset_reconnection()
	
	is_connected = true
	opened.emit({})

func _on_socket_error(reason = null) -> void:
	if not is_connected or (_connected_at == -1 and _last_connected_at != -1):
		_should_reconnect = true
	_last_close_reason = reason if reason else {'message' = "Connection error"}
	
	error.emit(_last_close_reason)

func _on_socket_closed() -> void:
	if not _requested_disconnect: _should_reconnect = true
	
	_last_close_reason = {'message' = "Connection lost"} if _last_close_reason.is_empty() else _last_close_reason
	
	var payload = {
		'was_requested' = _requested_disconnect,
		'will_reconnect' = not _requested_disconnect,
		'reason' = _last_close_reason
	}
	
	for channel in _channels:
		channel.close(payload, _should_reconnect)
	
	closed.emit(payload)

func _on_socket_data_received(packet) -> void:
	var response: Dictionary = JSON.parse_string(packet.get_string_from_utf8())
	if response.has("event"):
		var message = PhoenixUtils.get_message_from_dictionary(response)
		var ref = message.get_ref()
		if message.get_topic() == TOPIC_PHOENIX:
			if ref == _pending_heartbeat_ref:
				_pending_heartbeat_ref = EMPTY_REF
		else:
			for channel in _channels:
				if channel.is_member(message.get_topic(), message.get_join_ref()):
					channel.trigger(message)
