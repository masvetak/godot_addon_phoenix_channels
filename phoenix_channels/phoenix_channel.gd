class_name PhoenixChannel extends Node

signal on_join_result(event, payload)
signal on_event(event, payload, status)
signal on_error(error)
signal on_close(params)

enum ChannelStates {CLOSED, ERRORED, JOINED, JOINING, LEAVING}

const DEFAULT_REJOIN_AFTER_SECONDS: Array = [1, 2, 5, 10]
const DEFAULT_PENDING_REF_TIMEOUT_MS: int = 30000
const TOPIC_PHOENIX: String = "phoenix"
const STATUS = {
	ok = "ok",
	error = "error",
	timeout = "timeout"
}
const PRESENCE_EVENTS := {
	diff = "presence_diff",
	state = "presence_state"
}
const CHANNEL_EVENTS := {
	close = "phx_close",
	error = "phx_error",
	join = "phx_join",
	reply = "phx_reply",
	leave = "phx_leave"
}

var _state: ChannelStates = ChannelStates.CLOSED
var _topic: String = "": get = get_topic, set = set_topic
var _params: Dictionary = {}
var _joined_once: bool = false
var _socket: PhoenixSocket = null
var _join_ref: String = ""
var _pending_refs: Dictionary = {}
var _pending_ref_times: Dictionary = {}

var _rejoin_timer: Timer = null
var _should_rejoin_until_connected: bool = false
var _rejoin_pos: int = -1
var _presence: PhoenixPresence = null

# ------------------------------------------------------------------------------
# Build-in methods
# ------------------------------------------------------------------------------

func _init(socket: PhoenixSocket, topic: String, params : Dictionary = {}, presence = null):
	assert(topic != TOPIC_PHOENIX)
	_socket = socket
	_topic = topic
	_params = params
	_presence = presence
	
	_rejoin_timer = Timer.new()
	_rejoin_timer.set_autostart(false)
	_rejoin_timer.timeout.connect(_on_Timer_timeout)
	self.add_child(_rejoin_timer)
	
func _exit_tree():
	_clear_pending_refs()
	var _success = leave()
	
	"""
	Leaving the channel with leave() leads to the chain of events that eventually call on_close,
	but then in this specific case of exiting the tree, the event is not called,
	so force call it from here.
	"""	
	emit_signal("on_close", {message = "exit tree"})

# ------------------------------------------------------------------------------
# Public methods
# ------------------------------------------------------------------------------

func is_closed() -> bool: return _state == ChannelStates.CLOSED
func is_errored() -> bool: return _state == ChannelStates.ERRORED
func is_joined() -> bool: return _state == ChannelStates.JOINED
func is_joining() -> bool: return _state == ChannelStates.JOINING
func is_leaving() -> bool: return _state == ChannelStates.LEAVING

func set_topic(topic : String):
	assert(is_closed())
	_topic = topic
	
func get_topic() -> String:
	return _topic

func leave() -> bool:
	if !is_leaving() and !is_closed():
		var _success = push(CHANNEL_EVENTS.leave, {})
		_state = ChannelStates.LEAVING
		return true
		
	return false

func join() -> bool:
	if not _joined_once:
		return _rejoin()
	
	return false

func close(params := {}, should_rejoin := false):
	_joined_once = false
	_state = ChannelStates.CLOSED
	_clear_pending_refs()
	if _presence: _presence.clear()
	emit_signal("on_close", params)
	
	if should_rejoin:
		_start_rejoin()
		
func push(event : String, payload : Dictionary = {}) -> bool:
	if not can_push(event):
		return false

	_cleanup_expired_pending_refs()

	var ref = _socket.make_ref()
	_pending_refs[ref] = event
	_pending_ref_times[ref] = Time.get_ticks_msec()
	_socket.push(_socket.compose_message(event, payload, _topic, ref, _join_ref))
	return true

func can_push(event : String) -> bool:
	return _socket.can_push(event) and is_joined()
	
func is_member(topic, join_ref) -> bool:
	if topic != _topic:
		return false
		
	var is_lifecycle_event = (topic == CHANNEL_EVENTS.close or  topic == CHANNEL_EVENTS.error or 
	topic == CHANNEL_EVENTS.join or topic == CHANNEL_EVENTS.reply or topic == CHANNEL_EVENTS.leave)
	
	if(join_ref and is_lifecycle_event and join_ref != _join_ref):
		return false
	
	return true

func trigger(message : PhoenixMessage):
	var status : String = STATUS.ok
	if message.get_payload() != null and message.get_payload().has("status"):
		status = message.get_payload().status
	
	# Event related to the channel connection/status
	if message.get_ref() == _join_ref:
		match message.get_event():
			CHANNEL_EVENTS.error:
				var reset_rejoin := is_joined()
				_error(message.get_payload())
				_start_rejoin(reset_rejoin)
		
			CHANNEL_EVENTS.close:
				if _state == ChannelStates.LEAVING:
					close({reason = "leave"})
				else:
					close({reason = "unexpected_close"}, true)
		
			_:
				_state = ChannelStates.JOINED if status == STATUS.ok else ChannelStates.ERRORED
				
				if _state == ChannelStates.JOINED:
					_joined_once = true
					_rejoin_pos = -1
				else:
					_joined_once = false
					_start_rejoin()
					
				emit_signal("on_join_result", status, message.get_response())
	
	# Event related to push replies, presence or broadcasts
	else:
		var event := message.get_event()
		
		if event == PRESENCE_EVENTS.diff or event == PRESENCE_EVENTS.state:
			if _presence:
				emit_signal("on_event", event, message.get_payload(), STATUS.ok)
				
		else:		
			# Try to get event related to the reply
			if event == CHANNEL_EVENTS.reply:
				var pending_event = _get_pending_ref(message.get_ref())
				if pending_event:
					event = pending_event
					var _success = _pending_refs.erase(message.get_ref())
					_pending_ref_times.erase(message.get_ref())

			if event != CHANNEL_EVENTS.leave:
				emit_signal("on_event", event, message.get_response(), status)
			
#
# Implementation
#

func _error(error):
	_state = ChannelStates.ERRORED
	_clear_pending_refs()
	if _presence: _presence.clear()
	emit_signal("on_error", error)
	
func _start_rejoin(reset := false):
	if reset:
		_rejoin_pos = -1
		_joined_once = false		
		
	if _rejoin_pos < DEFAULT_REJOIN_AFTER_SECONDS.size() - 1:
		_rejoin_pos += 1
		
	_rejoin_timer.set_wait_time(DEFAULT_REJOIN_AFTER_SECONDS[_rejoin_pos])
	
	if _rejoin_timer.is_stopped():
		_rejoin_timer.start()

	_should_rejoin_until_connected = true
	
func _rejoin() -> bool:
	if _state == ChannelStates.JOINING or _state == ChannelStates.JOINED:
		return false
		
	else:
		if _socket.can_push(CHANNEL_EVENTS.join):
			if _should_rejoin_until_connected and !_rejoin_timer.is_stopped():
				_rejoin_timer.stop()
				_should_rejoin_until_connected = false
				
			_state = ChannelStates.JOINING
			
			var ref = _socket.make_ref()
			_join_ref = ref
			_socket.push(_socket.compose_message(CHANNEL_EVENTS.join, _params, _topic, ref, _join_ref))
			return true
			
		else:
			_should_rejoin_until_connected = true
			return false
			
func _get_pending_ref(ref):	
	if _pending_refs.has(ref):
		return _pending_refs[ref]
			
	return null
	
#
# Listeners
#

func _on_Timer_timeout():
	if _should_rejoin_until_connected:
		if not _joined_once:
			_cleanup_expired_pending_refs()
			var _success = _rejoin()

func _cleanup_expired_pending_refs() -> void:
	if _pending_ref_times.is_empty():
		return

	var now := Time.get_ticks_msec()
	var refs_to_delete: Array = []
	for ref in _pending_ref_times.keys():
		if now - int(_pending_ref_times[ref]) >= DEFAULT_PENDING_REF_TIMEOUT_MS:
			refs_to_delete.append(ref)

	for ref in refs_to_delete:
		_pending_refs.erase(ref)
		_pending_ref_times.erase(ref)

func _clear_pending_refs() -> void:
	_pending_refs.clear()
	_pending_ref_times.clear()
