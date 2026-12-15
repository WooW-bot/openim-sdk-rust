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

@optionalTypeArgs TResult maybeMap<TResult extends Object?>({TResult Function( FfiEvent_Connected value)?  connected,TResult Function( FfiEvent_Disconnected value)?  disconnected,TResult Function( FfiEvent_NewMessage value)?  newMessage,required TResult orElse(),}){
final _that = this;
switch (_that) {
case FfiEvent_Connected() when connected != null:
return connected(_that);case FfiEvent_Disconnected() when disconnected != null:
return disconnected(_that);case FfiEvent_NewMessage() when newMessage != null:
return newMessage(_that);case _:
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

@optionalTypeArgs TResult map<TResult extends Object?>({required TResult Function( FfiEvent_Connected value)  connected,required TResult Function( FfiEvent_Disconnected value)  disconnected,required TResult Function( FfiEvent_NewMessage value)  newMessage,}){
final _that = this;
switch (_that) {
case FfiEvent_Connected():
return connected(_that);case FfiEvent_Disconnected():
return disconnected(_that);case FfiEvent_NewMessage():
return newMessage(_that);}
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

@optionalTypeArgs TResult? mapOrNull<TResult extends Object?>({TResult? Function( FfiEvent_Connected value)?  connected,TResult? Function( FfiEvent_Disconnected value)?  disconnected,TResult? Function( FfiEvent_NewMessage value)?  newMessage,}){
final _that = this;
switch (_that) {
case FfiEvent_Connected() when connected != null:
return connected(_that);case FfiEvent_Disconnected() when disconnected != null:
return disconnected(_that);case FfiEvent_NewMessage() when newMessage != null:
return newMessage(_that);case _:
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

@optionalTypeArgs TResult maybeWhen<TResult extends Object?>({TResult Function()?  connected,TResult Function( String reason)?  disconnected,TResult Function( FfiMessage msg)?  newMessage,required TResult orElse(),}) {final _that = this;
switch (_that) {
case FfiEvent_Connected() when connected != null:
return connected();case FfiEvent_Disconnected() when disconnected != null:
return disconnected(_that.reason);case FfiEvent_NewMessage() when newMessage != null:
return newMessage(_that.msg);case _:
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

@optionalTypeArgs TResult when<TResult extends Object?>({required TResult Function()  connected,required TResult Function( String reason)  disconnected,required TResult Function( FfiMessage msg)  newMessage,}) {final _that = this;
switch (_that) {
case FfiEvent_Connected():
return connected();case FfiEvent_Disconnected():
return disconnected(_that.reason);case FfiEvent_NewMessage():
return newMessage(_that.msg);}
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

@optionalTypeArgs TResult? whenOrNull<TResult extends Object?>({TResult? Function()?  connected,TResult? Function( String reason)?  disconnected,TResult? Function( FfiMessage msg)?  newMessage,}) {final _that = this;
switch (_that) {
case FfiEvent_Connected() when connected != null:
return connected();case FfiEvent_Disconnected() when disconnected != null:
return disconnected(_that.reason);case FfiEvent_NewMessage() when newMessage != null:
return newMessage(_that.msg);case _:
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

// dart format on
