class_name PhoenixMessage extends RefCounted

const NO_REPLY_REF: String = ""
const GLOBAL_JOIN_REF: String = ""

var _message: Dictionary = {}: get = to_dictionary

# ------------------------------------------------------------------------------
# Build-in methods
# ------------------------------------------------------------------------------

func _init(topic: String, event: String, ref: String = NO_REPLY_REF, join_ref: String = GLOBAL_JOIN_REF, payload: Variant = null):
	_message = {
		'topic' = topic,
		'event' = event,
		'payload' = payload,
		'ref' = ref,
		'join_ref' = join_ref
	}
	
	if ref != NO_REPLY_REF: _message['ref'] = ref
	if join_ref != GLOBAL_JOIN_REF: _message['join_ref'] = join_ref

# ------------------------------------------------------------------------------
# Public methods
# ------------------------------------------------------------------------------

func get_topic() -> String: return _message['topic']
func get_event() -> String: return _message['event']
func get_payload() -> Variant: return _message['payload']
func get_ref() -> String: return _message['ref']
func get_join_ref() -> String: return _message['join_ref']

func get_response():
	if _message['payload'] != null and _message['payload'].has("response"): return _message['payload']['response']
	return _message['payload']

func to_dictionary() -> Dictionary:
	return _message
