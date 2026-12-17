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

@optionalTypeArgs TResult maybeMap<TResult extends Object?>({TResult Function( FfiEvent_Connected value)?  connected,TResult Function( FfiEvent_Disconnected value)?  disconnected,TResult Function( FfiEvent_KickedOffline value)?  kickedOffline,TResult Function( FfiEvent_UserTokenExpired value)?  userTokenExpired,TResult Function( FfiEvent_NewMessage value)?  newMessage,TResult Function( FfiEvent_MsgRevoked value)?  msgRevoked,TResult Function( FfiEvent_FriendChanged value)?  friendChanged,TResult Function( FfiEvent_GroupChanged value)?  groupChanged,TResult Function( FfiEvent_Notification value)?  notification,TResult Function( FfiEvent_UserOnlineStatusChanged value)?  userOnlineStatusChanged,TResult Function( FfiEvent_StreamMsg value)?  streamMsg,required TResult orElse(),}){
final _that = this;
switch (_that) {
case FfiEvent_Connected() when connected != null:
return connected(_that);case FfiEvent_Disconnected() when disconnected != null:
return disconnected(_that);case FfiEvent_KickedOffline() when kickedOffline != null:
return kickedOffline(_that);case FfiEvent_UserTokenExpired() when userTokenExpired != null:
return userTokenExpired(_that);case FfiEvent_NewMessage() when newMessage != null:
return newMessage(_that);case FfiEvent_MsgRevoked() when msgRevoked != null:
return msgRevoked(_that);case FfiEvent_FriendChanged() when friendChanged != null:
return friendChanged(_that);case FfiEvent_GroupChanged() when groupChanged != null:
return groupChanged(_that);case FfiEvent_Notification() when notification != null:
return notification(_that);case FfiEvent_UserOnlineStatusChanged() when userOnlineStatusChanged != null:
return userOnlineStatusChanged(_that);case FfiEvent_StreamMsg() when streamMsg != null:
return streamMsg(_that);case _:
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

@optionalTypeArgs TResult map<TResult extends Object?>({required TResult Function( FfiEvent_Connected value)  connected,required TResult Function( FfiEvent_Disconnected value)  disconnected,required TResult Function( FfiEvent_KickedOffline value)  kickedOffline,required TResult Function( FfiEvent_UserTokenExpired value)  userTokenExpired,required TResult Function( FfiEvent_NewMessage value)  newMessage,required TResult Function( FfiEvent_MsgRevoked value)  msgRevoked,required TResult Function( FfiEvent_FriendChanged value)  friendChanged,required TResult Function( FfiEvent_GroupChanged value)  groupChanged,required TResult Function( FfiEvent_Notification value)  notification,required TResult Function( FfiEvent_UserOnlineStatusChanged value)  userOnlineStatusChanged,required TResult Function( FfiEvent_StreamMsg value)  streamMsg,}){
final _that = this;
switch (_that) {
case FfiEvent_Connected():
return connected(_that);case FfiEvent_Disconnected():
return disconnected(_that);case FfiEvent_KickedOffline():
return kickedOffline(_that);case FfiEvent_UserTokenExpired():
return userTokenExpired(_that);case FfiEvent_NewMessage():
return newMessage(_that);case FfiEvent_MsgRevoked():
return msgRevoked(_that);case FfiEvent_FriendChanged():
return friendChanged(_that);case FfiEvent_GroupChanged():
return groupChanged(_that);case FfiEvent_Notification():
return notification(_that);case FfiEvent_UserOnlineStatusChanged():
return userOnlineStatusChanged(_that);case FfiEvent_StreamMsg():
return streamMsg(_that);}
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

@optionalTypeArgs TResult? mapOrNull<TResult extends Object?>({TResult? Function( FfiEvent_Connected value)?  connected,TResult? Function( FfiEvent_Disconnected value)?  disconnected,TResult? Function( FfiEvent_KickedOffline value)?  kickedOffline,TResult? Function( FfiEvent_UserTokenExpired value)?  userTokenExpired,TResult? Function( FfiEvent_NewMessage value)?  newMessage,TResult? Function( FfiEvent_MsgRevoked value)?  msgRevoked,TResult? Function( FfiEvent_FriendChanged value)?  friendChanged,TResult? Function( FfiEvent_GroupChanged value)?  groupChanged,TResult? Function( FfiEvent_Notification value)?  notification,TResult? Function( FfiEvent_UserOnlineStatusChanged value)?  userOnlineStatusChanged,TResult? Function( FfiEvent_StreamMsg value)?  streamMsg,}){
final _that = this;
switch (_that) {
case FfiEvent_Connected() when connected != null:
return connected(_that);case FfiEvent_Disconnected() when disconnected != null:
return disconnected(_that);case FfiEvent_KickedOffline() when kickedOffline != null:
return kickedOffline(_that);case FfiEvent_UserTokenExpired() when userTokenExpired != null:
return userTokenExpired(_that);case FfiEvent_NewMessage() when newMessage != null:
return newMessage(_that);case FfiEvent_MsgRevoked() when msgRevoked != null:
return msgRevoked(_that);case FfiEvent_FriendChanged() when friendChanged != null:
return friendChanged(_that);case FfiEvent_GroupChanged() when groupChanged != null:
return groupChanged(_that);case FfiEvent_Notification() when notification != null:
return notification(_that);case FfiEvent_UserOnlineStatusChanged() when userOnlineStatusChanged != null:
return userOnlineStatusChanged(_that);case FfiEvent_StreamMsg() when streamMsg != null:
return streamMsg(_that);case _:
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

@optionalTypeArgs TResult maybeWhen<TResult extends Object?>({TResult Function()?  connected,TResult Function( String reason)?  disconnected,TResult Function()?  kickedOffline,TResult Function()?  userTokenExpired,TResult Function( FfiMessage msg)?  newMessage,TResult Function( String conversationId,  PlatformInt64 seq)?  msgRevoked,TResult Function( int contentType,  String detail)?  friendChanged,TResult Function( int contentType,  String detail)?  groupChanged,TResult Function( int contentType,  String detail)?  notification,TResult Function( String userId,  Int32List platformIds)?  userOnlineStatusChanged,TResult Function( String conversationId,  String clientMsgId,  PlatformInt64 startIndex,  List<String> packets,  bool end)?  streamMsg,required TResult orElse(),}) {final _that = this;
switch (_that) {
case FfiEvent_Connected() when connected != null:
return connected();case FfiEvent_Disconnected() when disconnected != null:
return disconnected(_that.reason);case FfiEvent_KickedOffline() when kickedOffline != null:
return kickedOffline();case FfiEvent_UserTokenExpired() when userTokenExpired != null:
return userTokenExpired();case FfiEvent_NewMessage() when newMessage != null:
return newMessage(_that.msg);case FfiEvent_MsgRevoked() when msgRevoked != null:
return msgRevoked(_that.conversationId,_that.seq);case FfiEvent_FriendChanged() when friendChanged != null:
return friendChanged(_that.contentType,_that.detail);case FfiEvent_GroupChanged() when groupChanged != null:
return groupChanged(_that.contentType,_that.detail);case FfiEvent_Notification() when notification != null:
return notification(_that.contentType,_that.detail);case FfiEvent_UserOnlineStatusChanged() when userOnlineStatusChanged != null:
return userOnlineStatusChanged(_that.userId,_that.platformIds);case FfiEvent_StreamMsg() when streamMsg != null:
return streamMsg(_that.conversationId,_that.clientMsgId,_that.startIndex,_that.packets,_that.end);case _:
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

@optionalTypeArgs TResult when<TResult extends Object?>({required TResult Function()  connected,required TResult Function( String reason)  disconnected,required TResult Function()  kickedOffline,required TResult Function()  userTokenExpired,required TResult Function( FfiMessage msg)  newMessage,required TResult Function( String conversationId,  PlatformInt64 seq)  msgRevoked,required TResult Function( int contentType,  String detail)  friendChanged,required TResult Function( int contentType,  String detail)  groupChanged,required TResult Function( int contentType,  String detail)  notification,required TResult Function( String userId,  Int32List platformIds)  userOnlineStatusChanged,required TResult Function( String conversationId,  String clientMsgId,  PlatformInt64 startIndex,  List<String> packets,  bool end)  streamMsg,}) {final _that = this;
switch (_that) {
case FfiEvent_Connected():
return connected();case FfiEvent_Disconnected():
return disconnected(_that.reason);case FfiEvent_KickedOffline():
return kickedOffline();case FfiEvent_UserTokenExpired():
return userTokenExpired();case FfiEvent_NewMessage():
return newMessage(_that.msg);case FfiEvent_MsgRevoked():
return msgRevoked(_that.conversationId,_that.seq);case FfiEvent_FriendChanged():
return friendChanged(_that.contentType,_that.detail);case FfiEvent_GroupChanged():
return groupChanged(_that.contentType,_that.detail);case FfiEvent_Notification():
return notification(_that.contentType,_that.detail);case FfiEvent_UserOnlineStatusChanged():
return userOnlineStatusChanged(_that.userId,_that.platformIds);case FfiEvent_StreamMsg():
return streamMsg(_that.conversationId,_that.clientMsgId,_that.startIndex,_that.packets,_that.end);}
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

@optionalTypeArgs TResult? whenOrNull<TResult extends Object?>({TResult? Function()?  connected,TResult? Function( String reason)?  disconnected,TResult? Function()?  kickedOffline,TResult? Function()?  userTokenExpired,TResult? Function( FfiMessage msg)?  newMessage,TResult? Function( String conversationId,  PlatformInt64 seq)?  msgRevoked,TResult? Function( int contentType,  String detail)?  friendChanged,TResult? Function( int contentType,  String detail)?  groupChanged,TResult? Function( int contentType,  String detail)?  notification,TResult? Function( String userId,  Int32List platformIds)?  userOnlineStatusChanged,TResult? Function( String conversationId,  String clientMsgId,  PlatformInt64 startIndex,  List<String> packets,  bool end)?  streamMsg,}) {final _that = this;
switch (_that) {
case FfiEvent_Connected() when connected != null:
return connected();case FfiEvent_Disconnected() when disconnected != null:
return disconnected(_that.reason);case FfiEvent_KickedOffline() when kickedOffline != null:
return kickedOffline();case FfiEvent_UserTokenExpired() when userTokenExpired != null:
return userTokenExpired();case FfiEvent_NewMessage() when newMessage != null:
return newMessage(_that.msg);case FfiEvent_MsgRevoked() when msgRevoked != null:
return msgRevoked(_that.conversationId,_that.seq);case FfiEvent_FriendChanged() when friendChanged != null:
return friendChanged(_that.contentType,_that.detail);case FfiEvent_GroupChanged() when groupChanged != null:
return groupChanged(_that.contentType,_that.detail);case FfiEvent_Notification() when notification != null:
return notification(_that.contentType,_that.detail);case FfiEvent_UserOnlineStatusChanged() when userOnlineStatusChanged != null:
return userOnlineStatusChanged(_that.userId,_that.platformIds);case FfiEvent_StreamMsg() when streamMsg != null:
return streamMsg(_that.conversationId,_that.clientMsgId,_that.startIndex,_that.packets,_that.end);case _:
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

/// @nodoc


class FfiEvent_FriendChanged extends FfiEvent {
  const FfiEvent_FriendChanged({required this.contentType, required this.detail}): super._();
  

 final  int contentType;
 final  String detail;

/// Create a copy of FfiEvent
/// with the given fields replaced by the non-null parameter values.
@JsonKey(includeFromJson: false, includeToJson: false)
@pragma('vm:prefer-inline')
$FfiEvent_FriendChangedCopyWith<FfiEvent_FriendChanged> get copyWith => _$FfiEvent_FriendChangedCopyWithImpl<FfiEvent_FriendChanged>(this, _$identity);



@override
bool operator ==(Object other) {
  return identical(this, other) || (other.runtimeType == runtimeType&&other is FfiEvent_FriendChanged&&(identical(other.contentType, contentType) || other.contentType == contentType)&&(identical(other.detail, detail) || other.detail == detail));
}


@override
int get hashCode => Object.hash(runtimeType,contentType,detail);

@override
String toString() {
  return 'FfiEvent.friendChanged(contentType: $contentType, detail: $detail)';
}


}

/// @nodoc
abstract mixin class $FfiEvent_FriendChangedCopyWith<$Res> implements $FfiEventCopyWith<$Res> {
  factory $FfiEvent_FriendChangedCopyWith(FfiEvent_FriendChanged value, $Res Function(FfiEvent_FriendChanged) _then) = _$FfiEvent_FriendChangedCopyWithImpl;
@useResult
$Res call({
 int contentType, String detail
});




}
/// @nodoc
class _$FfiEvent_FriendChangedCopyWithImpl<$Res>
    implements $FfiEvent_FriendChangedCopyWith<$Res> {
  _$FfiEvent_FriendChangedCopyWithImpl(this._self, this._then);

  final FfiEvent_FriendChanged _self;
  final $Res Function(FfiEvent_FriendChanged) _then;

/// Create a copy of FfiEvent
/// with the given fields replaced by the non-null parameter values.
@pragma('vm:prefer-inline') $Res call({Object? contentType = null,Object? detail = null,}) {
  return _then(FfiEvent_FriendChanged(
contentType: null == contentType ? _self.contentType : contentType // ignore: cast_nullable_to_non_nullable
as int,detail: null == detail ? _self.detail : detail // ignore: cast_nullable_to_non_nullable
as String,
  ));
}


}

/// @nodoc


class FfiEvent_GroupChanged extends FfiEvent {
  const FfiEvent_GroupChanged({required this.contentType, required this.detail}): super._();
  

 final  int contentType;
 final  String detail;

/// Create a copy of FfiEvent
/// with the given fields replaced by the non-null parameter values.
@JsonKey(includeFromJson: false, includeToJson: false)
@pragma('vm:prefer-inline')
$FfiEvent_GroupChangedCopyWith<FfiEvent_GroupChanged> get copyWith => _$FfiEvent_GroupChangedCopyWithImpl<FfiEvent_GroupChanged>(this, _$identity);



@override
bool operator ==(Object other) {
  return identical(this, other) || (other.runtimeType == runtimeType&&other is FfiEvent_GroupChanged&&(identical(other.contentType, contentType) || other.contentType == contentType)&&(identical(other.detail, detail) || other.detail == detail));
}


@override
int get hashCode => Object.hash(runtimeType,contentType,detail);

@override
String toString() {
  return 'FfiEvent.groupChanged(contentType: $contentType, detail: $detail)';
}


}

/// @nodoc
abstract mixin class $FfiEvent_GroupChangedCopyWith<$Res> implements $FfiEventCopyWith<$Res> {
  factory $FfiEvent_GroupChangedCopyWith(FfiEvent_GroupChanged value, $Res Function(FfiEvent_GroupChanged) _then) = _$FfiEvent_GroupChangedCopyWithImpl;
@useResult
$Res call({
 int contentType, String detail
});




}
/// @nodoc
class _$FfiEvent_GroupChangedCopyWithImpl<$Res>
    implements $FfiEvent_GroupChangedCopyWith<$Res> {
  _$FfiEvent_GroupChangedCopyWithImpl(this._self, this._then);

  final FfiEvent_GroupChanged _self;
  final $Res Function(FfiEvent_GroupChanged) _then;

/// Create a copy of FfiEvent
/// with the given fields replaced by the non-null parameter values.
@pragma('vm:prefer-inline') $Res call({Object? contentType = null,Object? detail = null,}) {
  return _then(FfiEvent_GroupChanged(
contentType: null == contentType ? _self.contentType : contentType // ignore: cast_nullable_to_non_nullable
as int,detail: null == detail ? _self.detail : detail // ignore: cast_nullable_to_non_nullable
as String,
  ));
}


}

/// @nodoc


class FfiEvent_Notification extends FfiEvent {
  const FfiEvent_Notification({required this.contentType, required this.detail}): super._();
  

 final  int contentType;
 final  String detail;

/// Create a copy of FfiEvent
/// with the given fields replaced by the non-null parameter values.
@JsonKey(includeFromJson: false, includeToJson: false)
@pragma('vm:prefer-inline')
$FfiEvent_NotificationCopyWith<FfiEvent_Notification> get copyWith => _$FfiEvent_NotificationCopyWithImpl<FfiEvent_Notification>(this, _$identity);



@override
bool operator ==(Object other) {
  return identical(this, other) || (other.runtimeType == runtimeType&&other is FfiEvent_Notification&&(identical(other.contentType, contentType) || other.contentType == contentType)&&(identical(other.detail, detail) || other.detail == detail));
}


@override
int get hashCode => Object.hash(runtimeType,contentType,detail);

@override
String toString() {
  return 'FfiEvent.notification(contentType: $contentType, detail: $detail)';
}


}

/// @nodoc
abstract mixin class $FfiEvent_NotificationCopyWith<$Res> implements $FfiEventCopyWith<$Res> {
  factory $FfiEvent_NotificationCopyWith(FfiEvent_Notification value, $Res Function(FfiEvent_Notification) _then) = _$FfiEvent_NotificationCopyWithImpl;
@useResult
$Res call({
 int contentType, String detail
});




}
/// @nodoc
class _$FfiEvent_NotificationCopyWithImpl<$Res>
    implements $FfiEvent_NotificationCopyWith<$Res> {
  _$FfiEvent_NotificationCopyWithImpl(this._self, this._then);

  final FfiEvent_Notification _self;
  final $Res Function(FfiEvent_Notification) _then;

/// Create a copy of FfiEvent
/// with the given fields replaced by the non-null parameter values.
@pragma('vm:prefer-inline') $Res call({Object? contentType = null,Object? detail = null,}) {
  return _then(FfiEvent_Notification(
contentType: null == contentType ? _self.contentType : contentType // ignore: cast_nullable_to_non_nullable
as int,detail: null == detail ? _self.detail : detail // ignore: cast_nullable_to_non_nullable
as String,
  ));
}


}

/// @nodoc


class FfiEvent_UserOnlineStatusChanged extends FfiEvent {
  const FfiEvent_UserOnlineStatusChanged({required this.userId, required this.platformIds}): super._();
  

 final  String userId;
 final  Int32List platformIds;

/// Create a copy of FfiEvent
/// with the given fields replaced by the non-null parameter values.
@JsonKey(includeFromJson: false, includeToJson: false)
@pragma('vm:prefer-inline')
$FfiEvent_UserOnlineStatusChangedCopyWith<FfiEvent_UserOnlineStatusChanged> get copyWith => _$FfiEvent_UserOnlineStatusChangedCopyWithImpl<FfiEvent_UserOnlineStatusChanged>(this, _$identity);



@override
bool operator ==(Object other) {
  return identical(this, other) || (other.runtimeType == runtimeType&&other is FfiEvent_UserOnlineStatusChanged&&(identical(other.userId, userId) || other.userId == userId)&&const DeepCollectionEquality().equals(other.platformIds, platformIds));
}


@override
int get hashCode => Object.hash(runtimeType,userId,const DeepCollectionEquality().hash(platformIds));

@override
String toString() {
  return 'FfiEvent.userOnlineStatusChanged(userId: $userId, platformIds: $platformIds)';
}


}

/// @nodoc
abstract mixin class $FfiEvent_UserOnlineStatusChangedCopyWith<$Res> implements $FfiEventCopyWith<$Res> {
  factory $FfiEvent_UserOnlineStatusChangedCopyWith(FfiEvent_UserOnlineStatusChanged value, $Res Function(FfiEvent_UserOnlineStatusChanged) _then) = _$FfiEvent_UserOnlineStatusChangedCopyWithImpl;
@useResult
$Res call({
 String userId, Int32List platformIds
});




}
/// @nodoc
class _$FfiEvent_UserOnlineStatusChangedCopyWithImpl<$Res>
    implements $FfiEvent_UserOnlineStatusChangedCopyWith<$Res> {
  _$FfiEvent_UserOnlineStatusChangedCopyWithImpl(this._self, this._then);

  final FfiEvent_UserOnlineStatusChanged _self;
  final $Res Function(FfiEvent_UserOnlineStatusChanged) _then;

/// Create a copy of FfiEvent
/// with the given fields replaced by the non-null parameter values.
@pragma('vm:prefer-inline') $Res call({Object? userId = null,Object? platformIds = null,}) {
  return _then(FfiEvent_UserOnlineStatusChanged(
userId: null == userId ? _self.userId : userId // ignore: cast_nullable_to_non_nullable
as String,platformIds: null == platformIds ? _self.platformIds : platformIds // ignore: cast_nullable_to_non_nullable
as Int32List,
  ));
}


}

/// @nodoc


class FfiEvent_StreamMsg extends FfiEvent {
  const FfiEvent_StreamMsg({required this.conversationId, required this.clientMsgId, required this.startIndex, required final  List<String> packets, required this.end}): _packets = packets,super._();
  

 final  String conversationId;
 final  String clientMsgId;
 final  PlatformInt64 startIndex;
 final  List<String> _packets;
 List<String> get packets {
  if (_packets is EqualUnmodifiableListView) return _packets;
  // ignore: implicit_dynamic_type
  return EqualUnmodifiableListView(_packets);
}

 final  bool end;

/// Create a copy of FfiEvent
/// with the given fields replaced by the non-null parameter values.
@JsonKey(includeFromJson: false, includeToJson: false)
@pragma('vm:prefer-inline')
$FfiEvent_StreamMsgCopyWith<FfiEvent_StreamMsg> get copyWith => _$FfiEvent_StreamMsgCopyWithImpl<FfiEvent_StreamMsg>(this, _$identity);



@override
bool operator ==(Object other) {
  return identical(this, other) || (other.runtimeType == runtimeType&&other is FfiEvent_StreamMsg&&(identical(other.conversationId, conversationId) || other.conversationId == conversationId)&&(identical(other.clientMsgId, clientMsgId) || other.clientMsgId == clientMsgId)&&(identical(other.startIndex, startIndex) || other.startIndex == startIndex)&&const DeepCollectionEquality().equals(other._packets, _packets)&&(identical(other.end, end) || other.end == end));
}


@override
int get hashCode => Object.hash(runtimeType,conversationId,clientMsgId,startIndex,const DeepCollectionEquality().hash(_packets),end);

@override
String toString() {
  return 'FfiEvent.streamMsg(conversationId: $conversationId, clientMsgId: $clientMsgId, startIndex: $startIndex, packets: $packets, end: $end)';
}


}

/// @nodoc
abstract mixin class $FfiEvent_StreamMsgCopyWith<$Res> implements $FfiEventCopyWith<$Res> {
  factory $FfiEvent_StreamMsgCopyWith(FfiEvent_StreamMsg value, $Res Function(FfiEvent_StreamMsg) _then) = _$FfiEvent_StreamMsgCopyWithImpl;
@useResult
$Res call({
 String conversationId, String clientMsgId, PlatformInt64 startIndex, List<String> packets, bool end
});




}
/// @nodoc
class _$FfiEvent_StreamMsgCopyWithImpl<$Res>
    implements $FfiEvent_StreamMsgCopyWith<$Res> {
  _$FfiEvent_StreamMsgCopyWithImpl(this._self, this._then);

  final FfiEvent_StreamMsg _self;
  final $Res Function(FfiEvent_StreamMsg) _then;

/// Create a copy of FfiEvent
/// with the given fields replaced by the non-null parameter values.
@pragma('vm:prefer-inline') $Res call({Object? conversationId = null,Object? clientMsgId = null,Object? startIndex = null,Object? packets = null,Object? end = null,}) {
  return _then(FfiEvent_StreamMsg(
conversationId: null == conversationId ? _self.conversationId : conversationId // ignore: cast_nullable_to_non_nullable
as String,clientMsgId: null == clientMsgId ? _self.clientMsgId : clientMsgId // ignore: cast_nullable_to_non_nullable
as String,startIndex: null == startIndex ? _self.startIndex : startIndex // ignore: cast_nullable_to_non_nullable
as PlatformInt64,packets: null == packets ? _self._packets : packets // ignore: cast_nullable_to_non_nullable
as List<String>,end: null == end ? _self.end : end // ignore: cast_nullable_to_non_nullable
as bool,
  ));
}


}

// dart format on
