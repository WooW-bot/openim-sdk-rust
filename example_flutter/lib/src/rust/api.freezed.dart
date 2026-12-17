// GENERATED CODE - DO NOT MODIFY BY HAND
// coverage:ignore-file
// ignore_for_file: type=lint
// ignore_for_file: unused_element, deprecated_member_use, deprecated_member_use_from_same_package, use_function_type_syntax_for_parameters, unnecessary_const, avoid_init_to_null, invalid_override_different_default_values_named, prefer_expression_function_bodies, annotate_overrides, invalid_annotation_target, unnecessary_question_mark

part of 'api.dart';

// **************************************************************************
// FreezedGenerator
// **************************************************************************

// dart format off
T _$identity<T>(T value) => value;
/// @nodoc
mixin _$FfiEvent {





@override
bool operator ==(Object other) {
  return identical(this, other) || (other.runtimeType == runtimeType&&other is FfiEvent);
}


@override
int get hashCode => runtimeType.hashCode;

@override
String toString() {
  return 'FfiEvent()';
}


}

/// @nodoc
class $FfiEventCopyWith<$Res>  {
$FfiEventCopyWith(FfiEvent _, $Res Function(FfiEvent) __);
}


/// Adds pattern-matching-related methods to [FfiEvent].
extension FfiEventPatterns on FfiEvent {
/// A variant of `map` that fallback to returning `orElse`.
///
/// It is equivalent to doing:
/// ```dart
/// switch (sealedClass) {
///   case final Subclass value:
///     return ...;
///   case _:
///     return orElse();
/// }
/// ```

@optionalTypeArgs TResult maybeMap<TResult extends Object?>({TResult Function( FfiEvent_Connected value)?  connected,TResult Function( FfiEvent_Disconnected value)?  disconnected,TResult Function( FfiEvent_KickedOffline value)?  kickedOffline,TResult Function( FfiEvent_UserTokenExpired value)?  userTokenExpired,TResult Function( FfiEvent_NewMessage value)?  newMessage,TResult Function( FfiEvent_MsgRevoked value)?  msgRevoked,required TResult orElse(),}){
final _that = this;
switch (_that) {
case FfiEvent_Connected() when connected != null:
return connected(_that);case FfiEvent_Disconnected() when disconnected != null:
return disconnected(_that);case FfiEvent_KickedOffline() when kickedOffline != null:
return kickedOffline(_that);case FfiEvent_UserTokenExpired() when userTokenExpired != null:
return userTokenExpired(_that);case FfiEvent_NewMessage() when newMessage != null:
return newMessage(_that);case FfiEvent_MsgRevoked() when msgRevoked != null:
return msgRevoked(_that);case _:
  return orElse();

}
}
/// A `switch`-like method, using callbacks.
///
/// Callbacks receives the raw object, upcasted.
/// It is equivalent to doing:
/// ```dart
/// switch (sealedClass) {
///   case final Subclass value:
///     return ...;
///   case final Subclass2 value:
///     return ...;
/// }
/// ```

@optionalTypeArgs TResult map<TResult extends Object?>({required TResult Function( FfiEvent_Connected value)  connected,required TResult Function( FfiEvent_Disconnected value)  disconnected,required TResult Function( FfiEvent_KickedOffline value)  kickedOffline,required TResult Function( FfiEvent_UserTokenExpired value)  userTokenExpired,required TResult Function( FfiEvent_NewMessage value)  newMessage,required TResult Function( FfiEvent_MsgRevoked value)  msgRevoked,}){
final _that = this;
switch (_that) {
case FfiEvent_Connected():
return connected(_that);case FfiEvent_Disconnected():
return disconnected(_that);case FfiEvent_KickedOffline():
return kickedOffline(_that);case FfiEvent_UserTokenExpired():
return userTokenExpired(_that);case FfiEvent_NewMessage():
return newMessage(_that);case FfiEvent_MsgRevoked():
return msgRevoked(_that);}
}
/// A variant of `map` that fallback to returning `null`.
///
/// It is equivalent to doing:
/// ```dart
/// switch (sealedClass) {
///   case final Subclass value:
///     return ...;
///   case _:
///     return null;
/// }
/// ```

@optionalTypeArgs TResult? mapOrNull<TResult extends Object?>({TResult? Function( FfiEvent_Connected value)?  connected,TResult? Function( FfiEvent_Disconnected value)?  disconnected,TResult? Function( FfiEvent_KickedOffline value)?  kickedOffline,TResult? Function( FfiEvent_UserTokenExpired value)?  userTokenExpired,TResult? Function( FfiEvent_NewMessage value)?  newMessage,TResult? Function( FfiEvent_MsgRevoked value)?  msgRevoked,}){
final _that = this;
switch (_that) {
case FfiEvent_Connected() when connected != null:
return connected(_that);case FfiEvent_Disconnected() when disconnected != null:
return disconnected(_that);case FfiEvent_KickedOffline() when kickedOffline != null:
return kickedOffline(_that);case FfiEvent_UserTokenExpired() when userTokenExpired != null:
return userTokenExpired(_that);case FfiEvent_NewMessage() when newMessage != null:
return newMessage(_that);case FfiEvent_MsgRevoked() when msgRevoked != null:
return msgRevoked(_that);case _:
  return null;

}
}
/// A variant of `when` that fallback to an `orElse` callback.
///
/// It is equivalent to doing:
/// ```dart
/// switch (sealedClass) {
///   case Subclass(:final field):
///     return ...;
///   case _:
///     return orElse();
/// }
/// ```

@optionalTypeArgs TResult maybeWhen<TResult extends Object?>({TResult Function()?  connected,TResult Function( String reason)?  disconnected,TResult Function()?  kickedOffline,TResult Function()?  userTokenExpired,TResult Function( FfiMessage msg)?  newMessage,TResult Function( String conversationId,  PlatformInt64 seq)?  msgRevoked,required TResult orElse(),}) {final _that = this;
switch (_that) {
case FfiEvent_Connected() when connected != null:
return connected();case FfiEvent_Disconnected() when disconnected != null:
return disconnected(_that.reason);case FfiEvent_KickedOffline() when kickedOffline != null:
return kickedOffline();case FfiEvent_UserTokenExpired() when userTokenExpired != null:
return userTokenExpired();case FfiEvent_NewMessage() when newMessage != null:
return newMessage(_that.msg);case FfiEvent_MsgRevoked() when msgRevoked != null:
return msgRevoked(_that.conversationId,_that.seq);case _:
  return orElse();

}
}
/// A `switch`-like method, using callbacks.
///
/// As opposed to `map`, this offers destructuring.
/// It is equivalent to doing:
/// ```dart
/// switch (sealedClass) {
///   case Subclass(:final field):
///     return ...;
///   case Subclass2(:final field2):
///     return ...;
/// }
/// ```

@optionalTypeArgs TResult when<TResult extends Object?>({required TResult Function()  connected,required TResult Function( String reason)  disconnected,required TResult Function()  kickedOffline,required TResult Function()  userTokenExpired,required TResult Function( FfiMessage msg)  newMessage,required TResult Function( String conversationId,  PlatformInt64 seq)  msgRevoked,}) {final _that = this;
switch (_that) {
case FfiEvent_Connected():
return connected();case FfiEvent_Disconnected():
return disconnected(_that.reason);case FfiEvent_KickedOffline():
return kickedOffline();case FfiEvent_UserTokenExpired():
return userTokenExpired();case FfiEvent_NewMessage():
return newMessage(_that.msg);case FfiEvent_MsgRevoked():
return msgRevoked(_that.conversationId,_that.seq);}
}
/// A variant of `when` that fallback to returning `null`
///
/// It is equivalent to doing:
/// ```dart
/// switch (sealedClass) {
///   case Subclass(:final field):
///     return ...;
///   case _:
///     return null;
/// }
/// ```

@optionalTypeArgs TResult? whenOrNull<TResult extends Object?>({TResult? Function()?  connected,TResult? Function( String reason)?  disconnected,TResult? Function()?  kickedOffline,TResult? Function()?  userTokenExpired,TResult? Function( FfiMessage msg)?  newMessage,TResult? Function( String conversationId,  PlatformInt64 seq)?  msgRevoked,}) {final _that = this;
switch (_that) {
case FfiEvent_Connected() when connected != null:
return connected();case FfiEvent_Disconnected() when disconnected != null:
return disconnected(_that.reason);case FfiEvent_KickedOffline() when kickedOffline != null:
return kickedOffline();case FfiEvent_UserTokenExpired() when userTokenExpired != null:
return userTokenExpired();case FfiEvent_NewMessage() when newMessage != null:
return newMessage(_that.msg);case FfiEvent_MsgRevoked() when msgRevoked != null:
return msgRevoked(_that.conversationId,_that.seq);case _:
  return null;

}
}

}

/// @nodoc


class FfiEvent_Connected extends FfiEvent {
  const FfiEvent_Connected(): super._();
  






@override
bool operator ==(Object other) {
  return identical(this, other) || (other.runtimeType == runtimeType&&other is FfiEvent_Connected);
}


@override
int get hashCode => runtimeType.hashCode;

@override
String toString() {
  return 'FfiEvent.connected()';
}


}




/// @nodoc


class FfiEvent_Disconnected extends FfiEvent {
  const FfiEvent_Disconnected({required this.reason}): super._();
  

 final  String reason;

/// Create a copy of FfiEvent
/// with the given fields replaced by the non-null parameter values.
@JsonKey(includeFromJson: false, includeToJson: false)
@pragma('vm:prefer-inline')
$FfiEvent_DisconnectedCopyWith<FfiEvent_Disconnected> get copyWith => _$FfiEvent_DisconnectedCopyWithImpl<FfiEvent_Disconnected>(this, _$identity);



@override
bool operator ==(Object other) {
  return identical(this, other) || (other.runtimeType == runtimeType&&other is FfiEvent_Disconnected&&(identical(other.reason, reason) || other.reason == reason));
}


@override
int get hashCode => Object.hash(runtimeType,reason);

@override
String toString() {
  return 'FfiEvent.disconnected(reason: $reason)';
}


}

/// @nodoc
abstract mixin class $FfiEvent_DisconnectedCopyWith<$Res> implements $FfiEventCopyWith<$Res> {
  factory $FfiEvent_DisconnectedCopyWith(FfiEvent_Disconnected value, $Res Function(FfiEvent_Disconnected) _then) = _$FfiEvent_DisconnectedCopyWithImpl;
@useResult
$Res call({
 String reason
});




}
/// @nodoc
class _$FfiEvent_DisconnectedCopyWithImpl<$Res>
    implements $FfiEvent_DisconnectedCopyWith<$Res> {
  _$FfiEvent_DisconnectedCopyWithImpl(this._self, this._then);

  final FfiEvent_Disconnected _self;
  final $Res Function(FfiEvent_Disconnected) _then;

/// Create a copy of FfiEvent
/// with the given fields replaced by the non-null parameter values.
@pragma('vm:prefer-inline') $Res call({Object? reason = null,}) {
  return _then(FfiEvent_Disconnected(
reason: null == reason ? _self.reason : reason // ignore: cast_nullable_to_non_nullable
as String,
  ));
}


}

/// @nodoc


class FfiEvent_KickedOffline extends FfiEvent {
  const FfiEvent_KickedOffline(): super._();
  






@override
bool operator ==(Object other) {
  return identical(this, other) || (other.runtimeType == runtimeType&&other is FfiEvent_KickedOffline);
}


@override
int get hashCode => runtimeType.hashCode;

@override
String toString() {
  return 'FfiEvent.kickedOffline()';
}


}




/// @nodoc


class FfiEvent_UserTokenExpired extends FfiEvent {
  const FfiEvent_UserTokenExpired(): super._();
  






@override
bool operator ==(Object other) {
  return identical(this, other) || (other.runtimeType == runtimeType&&other is FfiEvent_UserTokenExpired);
}


@override
int get hashCode => runtimeType.hashCode;

@override
String toString() {
  return 'FfiEvent.userTokenExpired()';
}


}




/// @nodoc


class FfiEvent_NewMessage extends FfiEvent {
  const FfiEvent_NewMessage({required this.msg}): super._();
  

 final  FfiMessage msg;

/// Create a copy of FfiEvent
/// with the given fields replaced by the non-null parameter values.
@JsonKey(includeFromJson: false, includeToJson: false)
@pragma('vm:prefer-inline')
$FfiEvent_NewMessageCopyWith<FfiEvent_NewMessage> get copyWith => _$FfiEvent_NewMessageCopyWithImpl<FfiEvent_NewMessage>(this, _$identity);



@override
bool operator ==(Object other) {
  return identical(this, other) || (other.runtimeType == runtimeType&&other is FfiEvent_NewMessage&&(identical(other.msg, msg) || other.msg == msg));
}


@override
int get hashCode => Object.hash(runtimeType,msg);

@override
String toString() {
  return 'FfiEvent.newMessage(msg: $msg)';
}


}

/// @nodoc
abstract mixin class $FfiEvent_NewMessageCopyWith<$Res> implements $FfiEventCopyWith<$Res> {
  factory $FfiEvent_NewMessageCopyWith(FfiEvent_NewMessage value, $Res Function(FfiEvent_NewMessage) _then) = _$FfiEvent_NewMessageCopyWithImpl;
@useResult
$Res call({
 FfiMessage msg
});




}
/// @nodoc
class _$FfiEvent_NewMessageCopyWithImpl<$Res>
    implements $FfiEvent_NewMessageCopyWith<$Res> {
  _$FfiEvent_NewMessageCopyWithImpl(this._self, this._then);

  final FfiEvent_NewMessage _self;
  final $Res Function(FfiEvent_NewMessage) _then;

/// Create a copy of FfiEvent
/// with the given fields replaced by the non-null parameter values.
@pragma('vm:prefer-inline') $Res call({Object? msg = null,}) {
  return _then(FfiEvent_NewMessage(
msg: null == msg ? _self.msg : msg // ignore: cast_nullable_to_non_nullable
as FfiMessage,
  ));
}


}

/// @nodoc


class FfiEvent_MsgRevoked extends FfiEvent {
  const FfiEvent_MsgRevoked({required this.conversationId, required this.seq}): super._();
  

 final  String conversationId;
 final  PlatformInt64 seq;

/// Create a copy of FfiEvent
/// with the given fields replaced by the non-null parameter values.
@JsonKey(includeFromJson: false, includeToJson: false)
@pragma('vm:prefer-inline')
$FfiEvent_MsgRevokedCopyWith<FfiEvent_MsgRevoked> get copyWith => _$FfiEvent_MsgRevokedCopyWithImpl<FfiEvent_MsgRevoked>(this, _$identity);



@override
bool operator ==(Object other) {
  return identical(this, other) || (other.runtimeType == runtimeType&&other is FfiEvent_MsgRevoked&&(identical(other.conversationId, conversationId) || other.conversationId == conversationId)&&(identical(other.seq, seq) || other.seq == seq));
}


@override
int get hashCode => Object.hash(runtimeType,conversationId,seq);

@override
String toString() {
  return 'FfiEvent.msgRevoked(conversationId: $conversationId, seq: $seq)';
}


}

/// @nodoc
abstract mixin class $FfiEvent_MsgRevokedCopyWith<$Res> implements $FfiEventCopyWith<$Res> {
  factory $FfiEvent_MsgRevokedCopyWith(FfiEvent_MsgRevoked value, $Res Function(FfiEvent_MsgRevoked) _then) = _$FfiEvent_MsgRevokedCopyWithImpl;
@useResult
$Res call({
 String conversationId, PlatformInt64 seq
});




}
/// @nodoc
class _$FfiEvent_MsgRevokedCopyWithImpl<$Res>
    implements $FfiEvent_MsgRevokedCopyWith<$Res> {
  _$FfiEvent_MsgRevokedCopyWithImpl(this._self, this._then);

  final FfiEvent_MsgRevoked _self;
  final $Res Function(FfiEvent_MsgRevoked) _then;

/// Create a copy of FfiEvent
/// with the given fields replaced by the non-null parameter values.
@pragma('vm:prefer-inline') $Res call({Object? conversationId = null,Object? seq = null,}) {
  return _then(FfiEvent_MsgRevoked(
conversationId: null == conversationId ? _self.conversationId : conversationId // ignore: cast_nullable_to_non_nullable
as String,seq: null == seq ? _self.seq : seq // ignore: cast_nullable_to_non_nullable
as PlatformInt64,
  ));
}


}

// dart format on
