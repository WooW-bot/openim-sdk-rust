import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:file_selector/file_selector.dart';
import 'package:flutter/material.dart';
import 'package:flutter/services.dart';
import 'src/rust/api.dart';
import 'src/rust/frb_generated.dart';

Future<void> main() async {
  WidgetsFlutterBinding.ensureInitialized();
  await RustLib.init();
  runApp(const MaterialApp(home: ConversationListPage()));
}

/// 公共头像组件（优先显示网络头像，没有则显示昵称首字）
Widget buildAvatar(String url, String name) {
  final label = name.isNotEmpty ? name.characters.first : '?';
  if (url.isNotEmpty) {
    return CircleAvatar(
      backgroundImage: NetworkImage(url),
      onBackgroundImageError: (_, __) {},
      child: Text(label),
    );
  }
  return CircleAvatar(child: Text(label));
}

Map<String, dynamic>? tryDecodeJson(String raw) {
  try {
    final decoded = jsonDecode(raw);
    return decoded is Map<String, dynamic> ? decoded : null;
  } catch (_) {
    return null;
  }
}

String formatMsgPreview(int contentType, String rawContent) {
  final map = tryDecodeJson(rawContent);
  switch (contentType) {
    case 101:
      return (map?['content'] as String?) ?? rawContent;
    case 102:
      return '[图片]';
    case 103:
      final dur = map?['duration'];
      return dur != null ? '[语音 ${dur}s]' : '[语音]';
    case 104:
      final dur = map?['duration'];
      return dur != null ? '[视频 ${dur}s]' : '[视频]';
    case 105:
      final name = map?['fileName'] as String?;
      return name != null && name.isNotEmpty ? '[文件] $name' : '[文件]';
    case 106:
      return (map?['text'] as String?) ?? '[@消息]';
    case 108:
      final nick = map?['nickname'] as String?;
      return nick != null ? '[名片] $nick' : '[名片]';
    case 109:
      final desc = map?['description'] as String?;
      return desc != null && desc.isNotEmpty ? '[位置] $desc' : '[位置]';
    case 110:
      final desc = map?['description'] as String?;
      return desc != null && desc.isNotEmpty ? '[自定义] $desc' : '[自定义消息]';
    case 113:
      return '[正在输入...]';
    case 114:
      return (map?['text'] as String?) ?? '[引用消息]';
    case 111:
    case 2101:
      return '[撤回了一条消息]';
    case 1501:
      return '[创建了群聊]';
    case >= 1502 && <= 1520:
      return '[群通知]';
    case >= 1201 && <= 1210:
      return '[好友通知]';
    default:
      if (map != null) {
        if (map['content'] is String) return map['content'] as String;
        if (map.containsKey('detail')) return '[系统通知]';
      }
      return rawContent;
  }
}

String? extractPictureUrl(String rawContent) {
  final map = tryDecodeJson(rawContent);
  if (map == null) return null;
  return (map['snapshotPicture']?['url'] ??
          map['bigPicture']?['url'] ??
          map['sourcePicture']?['url'])
      as String?;
}

void showSnack(BuildContext context, String msg) {
  if (!context.mounted) return;
  ScaffoldMessenger.of(context).showSnackBar(SnackBar(content: Text(msg)));
}

/// 1. 会话列表页
class ConversationListPage extends StatefulWidget {
  const ConversationListPage({super.key});

  @override
  State<ConversationListPage> createState() => _ConversationListPageState();
}

class _ConversationListPageState extends State<ConversationListPage> {
  List<FfiConversation> _convs = [];
  String _status = '未连接';
  bool _loggedIn = false;
  String _selfUserId = '';
  int _globalRecvMsgOpt = 0;

  Future<void> _refreshConversations() async {
    final list = await listConversations();
    if (mounted) {
      setState(() {
        _convs = list;
        _status = '已连接 (${list.length}个会话)';
      });
    }
  }

  Future<void> _refreshGlobalOpt() async {
    try {
      final profile = await getSelfUserInfo();
      if (mounted) {
        setState(() => _globalRecvMsgOpt = profile.globalRecvMsgOpt);
      }
    } catch (_) {}
  }

  Future<void> _loginAndSync() async {
    final uidCtrl = TextEditingController(text: '8214060752');
    final apiCtrl = TextEditingController(text: 'http://127.0.0.1:10002');
    final wsCtrl = TextEditingController(text: 'ws://127.0.0.1:10001');
    final confirmed = await showDialog<bool>(
      context: context,
      builder: (ctx) => AlertDialog(
        title: const Text('登录 OpenIM'),
        content: Column(
          mainAxisSize: MainAxisSize.min,
          children: [
            TextField(
              controller: uidCtrl,
              decoration: const InputDecoration(labelText: 'userID'),
            ),
            TextField(
              controller: apiCtrl,
              decoration: const InputDecoration(labelText: 'API 地址'),
            ),
            TextField(
              controller: wsCtrl,
              decoration: const InputDecoration(labelText: 'WS 地址'),
            ),
          ],
        ),
        actions: [
          TextButton(
            onPressed: () => Navigator.pop(ctx, false),
            child: const Text('取消'),
          ),
          TextButton(
            onPressed: () => Navigator.pop(ctx, true),
            child: const Text('登录'),
          ),
        ],
      ),
    );
    if (confirmed != true) return;
    final uid = uidCtrl.text.trim();
    if (uid.isEmpty) return;

    try {
      final dbPath = '${Directory.systemTemp.path}/openim_$uid.db';
      await loginAndConnect(
        apiAddr: apiCtrl.text.trim(),
        wsAddr: wsCtrl.text.trim(),
        userId: uid,
        dbPath: dbPath,
      );
      _selfUserId = uid;
      await _refreshGlobalOpt();
      listenEvents().listen((ev) async {
        if (ev is FfiEvent_Connected) {
          if (mounted) setState(() => _status = '已连接');
        } else if (ev is FfiEvent_Disconnected) {
          if (mounted) setState(() => _status = '已断开: ${ev.reason}');
        } else if (ev is FfiEvent_KickedOffline) {
          if (mounted) {
            setState(() {
              _loggedIn = false;
              _status = '已被踢下线';
            });
            showSnack(context, '账号已在其他设备登录，当前已被踢下线');
          }
        } else if (ev is FfiEvent_NewMessage) {
          await _refreshConversations();
          if (ev.msg.sendId != _selfUserId &&
              ev.msg.contentType < 1000 &&
              _globalRecvMsgOpt == 0) {
            final idx = _convs.indexWhere(
              (c) => c.conversationId == ev.msg.conversationId,
            );
            final convOpt = idx >= 0 ? _convs[idx].recvMsgOpt : 0;
            if (convOpt == 0 && mounted) {
              SystemSound.play(SystemSoundType.alert);
              showSnack(
                context,
                '新消息 [${ev.msg.sendId}]: ${formatMsgPreview(ev.msg.contentType, ev.msg.content)}',
              );
            }
          }
        } else if (ev is FfiEvent_MsgRevoked ||
            ev is FfiEvent_Notification) {
          await _refreshConversations();
        }
      });
      await _refreshConversations();
      if (mounted) setState(() => _loggedIn = true);
    } catch (e) {
      if (mounted) showSnack(context, '登录失败: $e');
    }
  }

  Future<void> _logout() async {
    await logout();
    if (mounted) {
      setState(() {
        _loggedIn = false;
        _convs = [];
        _status = '已登出';
      });
    }
  }

  Future<void> _openChat(
    String convId,
    String peerId,
    int convType,
    String title,
  ) async {
    await markConversationRead(conversationId: convId);
    if (!mounted) return;
    await Navigator.push(
      context,
      MaterialPageRoute(
        builder: (_) => ChatPage(
          conversationId: convId,
          peerId: peerId,
          conversationType: convType,
          title: title,
        ),
      ),
    );
    await _refreshConversations();
  }

  Future<void> _showConvActions(FfiConversation c) async {
    await showModalBottomSheet<void>(
      context: context,
      builder: (ctx) => SafeArea(
        child: Column(
          mainAxisSize: MainAxisSize.min,
          children: [
            ListTile(
              leading: Icon(c.isPinned ? Icons.push_pin_outlined : Icons.push_pin),
              title: Text(c.isPinned ? '取消置顶' : '置顶会话'),
              onTap: () async {
                Navigator.pop(ctx);
                try {
                  await setConversationPinned(
                    conversationId: c.conversationId,
                    conversationType: c.conversationType,
                    isPinned: !c.isPinned,
                  );
                  await _refreshConversations();
                } catch (e) {
                  if (mounted) showSnack(context, '置顶失败: $e');
                }
              },
            ),
            ListTile(
              leading: Icon(
                c.recvMsgOpt == 0
                    ? Icons.notifications_off
                    : Icons.notifications_active,
              ),
              title: Text(c.recvMsgOpt == 0 ? '开启免打扰' : '关闭免打扰'),
              onTap: () async {
                Navigator.pop(ctx);
                try {
                  await setConversationRecvMsgOpt(
                    conversationId: c.conversationId,
                    conversationType: c.conversationType,
                    recvMsgOpt: c.recvMsgOpt == 0 ? 2 : 0,
                  );
                  await _refreshConversations();
                } catch (e) {
                  if (mounted) showSnack(context, '设置免打扰失败: $e');
                }
              },
            ),
            ListTile(
              leading: const Icon(Icons.delete_sweep, color: Colors.red),
              title: const Text('清空聊天记录', style: TextStyle(color: Colors.red)),
              onTap: () async {
                Navigator.pop(ctx);
                await clearConversationMessages(conversationId: c.conversationId);
                await _refreshConversations();
              },
            ),
          ],
        ),
      ),
    );
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(
        title: Text('会话列表 ($_status)'),
        actions: [
          if (_loggedIn) ...[
            IconButton(
              tooltip: '好友',
              icon: const Icon(Icons.people),
              onPressed: () => Navigator.push(
                context,
                MaterialPageRoute(builder: (_) => const FriendListPage()),
              ),
            ),
            IconButton(
              tooltip: '群组',
              icon: const Icon(Icons.groups),
              onPressed: () => Navigator.push(
                context,
                MaterialPageRoute(builder: (_) => const GroupListPage()),
              ),
            ),
            IconButton(
              tooltip: '个人资料',
              icon: const Icon(Icons.person),
              onPressed: () async {
                await Navigator.push(
                  context,
                  MaterialPageRoute(builder: (_) => const ProfilePage()),
                );
                await _refreshGlobalOpt();
              },
            ),
            TextButton(onPressed: _logout, child: const Text('登出')),
          ] else
            TextButton(onPressed: _loginAndSync, child: const Text('登录并同步')),
        ],
      ),
      body: ListView.builder(
        itemCount: _convs.length,
        itemBuilder: (_, i) {
          final c = _convs[i];
          final displayName = c.peerNickname.isNotEmpty
              ? c.peerNickname
              : c.peerId;
          return ListTile(
            tileColor: c.isPinned ? Colors.grey.shade100 : null,
            leading: buildAvatar(c.peerFaceUrl, displayName),
            title: Row(
              children: [
                Expanded(child: Text(displayName)),
                if (c.isPinned)
                  const Padding(
                    padding: EdgeInsets.only(left: 4),
                    child: Icon(Icons.push_pin, size: 14, color: Colors.grey),
                  ),
                if (c.recvMsgOpt != 0)
                  const Padding(
                    padding: EdgeInsets.only(left: 4),
                    child: Icon(
                      Icons.notifications_off,
                      size: 14,
                      color: Colors.grey,
                    ),
                  ),
              ],
            ),
            subtitle: Text(
              formatMsgPreview(c.latestMsgContentType, c.latestMsg),
              maxLines: 1,
              overflow: TextOverflow.ellipsis,
            ),
            trailing: c.unreadCount > 0
                ? CircleAvatar(
                    radius: 12,
                    backgroundColor: Colors.red,
                    child: Text(
                      '${c.unreadCount}',
                      style: const TextStyle(color: Colors.white, fontSize: 12),
                    ),
                  )
                : null,
            onTap: () => _openChat(
              c.conversationId,
              c.peerId,
              c.conversationType,
              displayName,
            ),
            onLongPress: () => _showConvActions(c),
          );
        },
      ),
    );
  }
}

/// 2. 好友列表与关系管理页
class FriendListPage extends StatefulWidget {
  const FriendListPage({super.key});

  @override
  State<FriendListPage> createState() => _FriendListPageState();
}

class _FriendListPageState extends State<FriendListPage> {
  List<FfiFriend> _friends = [];
  List<FfiFriendApplication> _apps = [];
  List<FfiBlackInfo> _blacks = [];

  @override
  void initState() {
    super.initState();
    _load();
    listenEvents().listen((ev) {
      if (ev is FfiEvent_FriendChanged) {
        _load();
      }
    });
  }

  Future<void> _load() async {
    final local = await getLocalFriendList();
    if (mounted && local.isNotEmpty) {
      setState(() => _friends = local);
    }
    try {
      final list = await getFriendList();
      final apps = await getRecvFriendApplicationList();
      final blacks = await getBlackList();
      if (mounted) {
        setState(() {
          _friends = list;
          _apps = apps;
          _blacks = blacks;
        });
      }
    } catch (e) {
      if (mounted) showSnack(context, '刷新好友失败: $e');
    }
  }

  Future<void> _addFriendDialog() async {
    final idCtrl = TextEditingController();
    final msgCtrl = TextEditingController(text: '你好，我想加你为好友');
    final ok = await showDialog<bool>(
      context: context,
      builder: (ctx) => AlertDialog(
        title: const Text('添加好友'),
        content: Column(
          mainAxisSize: MainAxisSize.min,
          children: [
            TextField(
              controller: idCtrl,
              decoration: const InputDecoration(labelText: '对方 userID'),
            ),
            TextField(
              controller: msgCtrl,
              decoration: const InputDecoration(labelText: '验证消息'),
            ),
          ],
        ),
        actions: [
          TextButton(
            onPressed: () => Navigator.pop(ctx, false),
            child: const Text('取消'),
          ),
          TextButton(
            onPressed: () => Navigator.pop(ctx, true),
            child: const Text('发送'),
          ),
        ],
      ),
    );
    if (ok == true && idCtrl.text.trim().isNotEmpty) {
      try {
        await addFriend(
          toUserId: idCtrl.text.trim(),
          reqMsg: msgCtrl.text.trim(),
        );
        if (mounted) showSnack(context, '好友申请已发送');
      } catch (e) {
        if (mounted) showSnack(context, '发送失败: $e');
      }
    }
  }

  @override
  Widget build(BuildContext context) {
    return DefaultTabController(
      length: 3,
      child: Scaffold(
        appBar: AppBar(
          title: Text('好友 (${_friends.length})'),
          actions: [
            IconButton(
              icon: const Icon(Icons.person_add),
              onPressed: _addFriendDialog,
            ),
          ],
          bottom: TabBar(
            tabs: [
              Tab(text: '好友 (${_friends.length})'),
              Tab(text: '新申请 (${_apps.length})'),
              Tab(text: '黑名单 (${_blacks.length})'),
            ],
          ),
        ),
        body: TabBarView(
          children: [
            ListView.builder(
              itemCount: _friends.length,
              itemBuilder: (_, i) {
                final f = _friends[i];
                final displayName = f.remark.isNotEmpty
                    ? '${f.remark} (${f.nickname})'
                    : (f.nickname.isNotEmpty ? f.nickname : f.userId);
                return ListTile(
                  leading: buildAvatar(f.faceUrl, displayName),
                  title: Text(displayName),
                  subtitle: Text('ID: ${f.userId}'),
                  trailing: PopupMenuButton<String>(
                    onSelected: (action) async {
                      if (action == 'black') {
                        await addBlack(blackUserId: f.userId, ex: '');
                        await _load();
                      } else if (action == 'delete') {
                        await deleteFriend(friendUserId: f.userId);
                        await _load();
                      }
                    },
                    itemBuilder: (_) => const [
                      PopupMenuItem(value: 'black', child: Text('加入黑名单')),
                      PopupMenuItem(value: 'delete', child: Text('删除好友')),
                    ],
                  ),
                );
              },
            ),
            ListView.builder(
              itemCount: _apps.length,
              itemBuilder: (_, i) {
                final a = _apps[i];
                return ListTile(
                  leading: buildAvatar(a.fromFaceUrl, a.fromNickname),
                  title: Text(
                    a.fromNickname.isNotEmpty ? a.fromNickname : a.fromUserId,
                  ),
                  subtitle: Text(a.reqMsg),
                  trailing: a.handleResult == 0
                      ? Row(
                          mainAxisSize: MainAxisSize.min,
                          children: [
                            TextButton(
                              onPressed: () async {
                                await acceptFriendApplication(
                                  fromUserId: a.fromUserId,
                                  handleMsg: '',
                                );
                                await _load();
                              },
                              child: const Text('同意'),
                            ),
                            TextButton(
                              onPressed: () async {
                                await refuseFriendApplication(
                                  fromUserId: a.fromUserId,
                                  handleMsg: '',
                                );
                                await _load();
                              },
                              child: const Text('拒绝'),
                            ),
                          ],
                        )
                      : Text(a.handleResult == 1 ? '已同意' : '已拒绝'),
                );
              },
            ),
            ListView.builder(
              itemCount: _blacks.length,
              itemBuilder: (_, i) {
                final b = _blacks[i];
                return ListTile(
                  leading: buildAvatar(b.faceUrl, b.nickname),
                  title: Text(b.nickname.isNotEmpty ? b.nickname : b.userId),
                  trailing: TextButton(
                    onPressed: () async {
                      await removeBlack(blackUserId: b.userId);
                      await _load();
                    },
                    child: const Text('移出'),
                  ),
                );
              },
            ),
          ],
        ),
      ),
    );
  }
}

/// 3. 聊天详情页
class ChatPage extends StatefulWidget {
  final String conversationId;
  final int conversationType;
  final String peerId;
  final String title;

  const ChatPage({
    super.key,
    required this.conversationId,
    required this.peerId,
    required this.title,
    required this.conversationType,
  });

  @override
  State<ChatPage> createState() => _ChatPageState();
}

class _ChatPageState extends State<ChatPage> {
  final _ctrl = TextEditingController();
  List<FfiMessage> _msgs = [];
  FfiMessage? _quotingMsg;
  StreamSubscription<FfiEvent>? _sub;

  @override
  void initState() {
    super.initState();
    _load();
    _sub = listenEvents().listen((ev) {
      if (ev is FfiEvent_NewMessage &&
          ev.msg.conversationId == widget.conversationId) {
        if (mounted) setState(() => _msgs.insert(0, ev.msg));
      } else if (ev is FfiEvent_MsgRevoked &&
          ev.conversationId == widget.conversationId) {
        _load();
      }
    });
  }

  @override
  void dispose() {
    _sub?.cancel();
    _ctrl.dispose();
    super.dispose();
  }

  Future<void> _load() async {
    final list = await syncAndList(
      conversationId: widget.conversationId,
      limit: 30,
    );
    if (mounted) setState(() => _msgs = list);
  }

  Future<void> _loadMore() async {
    if (_msgs.isEmpty) return;
    final oldestSeq = _msgs.last.seq;
    final older = await getHistoryMessages(
      conversationId: widget.conversationId,
      startSeq: oldestSeq,
      count: 30,
    );
    if (mounted && older.isNotEmpty) {
      setState(() => _msgs.addAll(older));
    } else if (mounted) {
      showSnack(context, '没有更多历史消息了');
    }
  }

  Future<void> _send() async {
    final text = _ctrl.text.trim();
    if (text.isEmpty) return;
    _ctrl.clear();

    try {
      if (_quotingMsg != null) {
        final q = _quotingMsg!;
        setState(() => _quotingMsg = null);
        await sendQuote(
          conversationType: widget.conversationType,
          targetId: widget.peerId,
          conversationId: widget.conversationId,
          quotedSeq: q.seq,
          text: text,
        );
      } else if (widget.conversationType == 3) {
        await sendGroupText(groupId: widget.peerId, text: text);
      } else {
        await sendText(recvId: widget.peerId, text: text);
      }
      await _load();
    } catch (e) {
      if (mounted) showSnack(context, '发送失败: $e');
    }
  }

  Future<void> _sendImage() async {
    const typeGroup = XTypeGroup(
      label: 'images',
      extensions: ['png', 'jpg', 'jpeg', 'gif', 'webp'],
      uniformTypeIdentifiers: ['public.image'],
    );
    final file = await openFile(acceptedTypeGroups: [typeGroup]);
    if (file == null) return;
    try {
      await sendPicture(
        conversationType: widget.conversationType,
        targetId: widget.peerId,
        filePath: file.path,
      );
      await _load();
    } catch (e) {
      if (mounted) showSnack(context, '发送图片失败: $e');
    }
  }

  Future<void> _sendAnyFile() async {
    final file = await openFile();
    if (file == null) return;
    try {
      await sendFile(
        conversationType: widget.conversationType,
        targetId: widget.peerId,
        filePath: file.path,
        fileName: file.name,
      );
      await _load();
    } catch (e) {
      if (mounted) showSnack(context, '发送文件失败: $e');
    }
  }

  Future<void> _searchDialog() async {
    final kwCtrl = TextEditingController();
    final kw = await showDialog<String>(
      context: context,
      builder: (ctx) => AlertDialog(
        title: const Text('搜索本地消息'),
        content: TextField(
          controller: kwCtrl,
          decoration: const InputDecoration(hintText: '输入关键词'),
        ),
        actions: [
          TextButton(
            onPressed: () => Navigator.pop(ctx),
            child: const Text('取消'),
          ),
          TextButton(
            onPressed: () => Navigator.pop(ctx, kwCtrl.text.trim()),
            child: const Text('搜索'),
          ),
        ],
      ),
    );
    if (kw == null || kw.isEmpty) return;
    final res = await searchLocalMessages(
      conversationId: widget.conversationId,
      keyword: kw,
      limit: 50,
    );
    if (!mounted) return;
    showDialog<void>(
      context: context,
      builder: (ctx) => AlertDialog(
        title: Text('搜索结果 (${res.length})'),
        content: SizedBox(
          width: 320,
          height: 300,
          child: ListView.builder(
            itemCount: res.length,
            itemBuilder: (_, i) => ListTile(
              title: Text(formatMsgPreview(res[i].contentType, res[i].content)),
              subtitle: Text('${res[i].sendId} · seq=${res[i].seq}'),
            ),
          ),
        ),
        actions: [
          TextButton(
            onPressed: () => Navigator.pop(ctx),
            child: const Text('关闭'),
          ),
        ],
      ),
    );
  }

  Widget _buildMsgBody(FfiMessage m) {
    final map = tryDecodeJson(m.content);
    if (m.contentType == 102) {
      final picUrl = extractPictureUrl(m.content);
      if (picUrl != null && picUrl.isNotEmpty) {
        return Align(
          alignment: Alignment.centerLeft,
          child: Image.network(picUrl, width: 180, fit: BoxFit.cover),
        );
      }
    } else if (m.contentType == 104) {
      final snap = map?['snapshotUrl'] as String?;
      final dur = map?['duration'] ?? 0;
      return Column(
        crossAxisAlignment: CrossAxisAlignment.start,
        children: [
          if (snap != null && snap.isNotEmpty)
            Image.network(snap, width: 180, fit: BoxFit.cover),
          Row(
            mainAxisSize: MainAxisSize.min,
            children: [
              const Icon(Icons.videocam, size: 18),
              const SizedBox(width: 4),
              Text('视频 (${dur}s)'),
            ],
          ),
        ],
      );
    } else if (m.contentType == 103) {
      final dur = map?['duration'] ?? 0;
      return Row(
        mainAxisSize: MainAxisSize.min,
        children: [
          const Icon(Icons.graphic_eq, size: 18),
          const SizedBox(width: 4),
          Text('语音消息 ${dur}s'),
        ],
      );
    } else if (m.contentType == 105) {
      final name = (map?['fileName'] as String?) ?? '文件';
      final size = map?['fileSize'] ?? 0;
      return Row(
        mainAxisSize: MainAxisSize.min,
        children: [
          const Icon(Icons.insert_drive_file, size: 18),
          const SizedBox(width: 4),
          Flexible(child: Text('$name ($size B)')),
        ],
      );
    } else if (m.contentType == 114) {
      final text = (map?['text'] as String?) ?? '';
      final qm = map?['quoteMessage'] as Map<String, dynamic>?;
      final qPreview = qm != null
          ? formatMsgPreview(
              (qm['contentType'] as num?)?.toInt() ?? 101,
              (qm['content'] as String?) ?? '',
            )
          : '';
      return Column(
        crossAxisAlignment: CrossAxisAlignment.start,
        children: [
          Text(text),
          if (qPreview.isNotEmpty)
            Container(
              margin: const EdgeInsets.only(top: 4),
              padding: const EdgeInsets.all(6),
              decoration: BoxDecoration(
                color: Colors.grey.shade200,
                borderRadius: BorderRadius.circular(4),
              ),
              child: Text(
                '回复: $qPreview',
                style: const TextStyle(fontSize: 12, color: Colors.black54),
              ),
            ),
        ],
      );
    }
    return Text(formatMsgPreview(m.contentType, m.content));
  }

  Future<void> _showMsgActions(FfiMessage m) async {
    await showModalBottomSheet<void>(
      context: context,
      builder: (ctx) => SafeArea(
        child: Column(
          mainAxisSize: MainAxisSize.min,
          children: [
            ListTile(
              leading: const Icon(Icons.reply),
              title: const Text('引用回复'),
              onTap: () {
                Navigator.pop(ctx);
                setState(() => _quotingMsg = m);
              },
            ),
            ListTile(
              leading: const Icon(Icons.undo),
              title: const Text('撤回消息'),
              onTap: () async {
                Navigator.pop(ctx);
                try {
                  await revokeMessage(
                    conversationId: widget.conversationId,
                    seq: m.seq,
                  );
                  await _load();
                } catch (e) {
                  if (mounted) showSnack(context, '撤回失败: $e');
                }
              },
            ),
            ListTile(
              leading: const Icon(Icons.delete, color: Colors.red),
              title: const Text('本地删除', style: TextStyle(color: Colors.red)),
              onTap: () async {
                Navigator.pop(ctx);
                await deleteMessage(
                  conversationId: widget.conversationId,
                  seq: m.seq,
                );
                await _load();
              },
            ),
          ],
        ),
      ),
    );
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(
        title: Text(widget.title),
        actions: [
          IconButton(icon: const Icon(Icons.search), onPressed: _searchDialog),
          TextButton(onPressed: _loadMore, child: const Text('加载更早')),
        ],
      ),
      body: Column(
        children: [
          Expanded(
            child: ListView.builder(
              reverse: true,
              itemCount: _msgs.length,
              itemBuilder: (_, i) {
                final m = _msgs[i];
                if (m.contentType >= 1000) {
                  return Padding(
                    padding: const EdgeInsets.symmetric(vertical: 6),
                    child: Center(
                      child: Text(
                        formatMsgPreview(m.contentType, m.content),
                        style: const TextStyle(color: Colors.grey, fontSize: 12),
                      ),
                    ),
                  );
                }
                return ListTile(
                  title: Text('${m.sendId} [seq=${m.seq}]'),
                  subtitle: _buildMsgBody(m),
                  onLongPress: () => _showMsgActions(m),
                );
              },
            ),
          ),
          if (_quotingMsg != null)
            Container(
              color: Colors.grey.shade200,
              padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 6),
              child: Row(
                children: [
                  Expanded(
                    child: Text(
                      '引用: ${formatMsgPreview(_quotingMsg!.contentType, _quotingMsg!.content)}',
                      maxLines: 1,
                      overflow: TextOverflow.ellipsis,
                    ),
                  ),
                  IconButton(
                    icon: const Icon(Icons.close, size: 18),
                    onPressed: () => setState(() => _quotingMsg = null),
                  ),
                ],
              ),
            ),
          Padding(
            padding: const EdgeInsets.all(8),
            child: Row(
              children: [
                Expanded(child: TextField(controller: _ctrl)),
                ElevatedButton(onPressed: _send, child: const Text('发送')),
                IconButton(icon: const Icon(Icons.image), onPressed: _sendImage),
                IconButton(
                  icon: const Icon(Icons.attach_file),
                  onPressed: _sendAnyFile,
                ),
                PopupMenuButton<String>(
                  icon: const Icon(Icons.add_circle_outline),
                  onSelected: (type) async {
                    if (type == 'location') {
                      await sendLocation(
                        conversationType: widget.conversationType,
                        targetId: widget.peerId,
                        description: '北京市天安门广场',
                        longitude: 116.3974,
                        latitude: 39.9093,
                      );
                    } else if (type == 'card') {
                      await sendCard(
                        conversationType: widget.conversationType,
                        targetId: widget.peerId,
                        userId: widget.peerId,
                        nickname: widget.title,
                        faceUrl: '',
                        ex: '',
                      );
                    }
                    await _load();
                  },
                  itemBuilder: (_) => const [
                    PopupMenuItem(value: 'location', child: Text('发送位置')),
                    PopupMenuItem(value: 'card', child: Text('发送名片')),
                  ],
                ),
              ],
            ),
          ),
        ],
      ),
    );
  }
}

/// 4. 群列表与群管理页
class GroupListPage extends StatefulWidget {
  const GroupListPage({super.key});

  @override
  State<GroupListPage> createState() => _GroupListPageState();
}

class _GroupListPageState extends State<GroupListPage> {
  List<FfiGroup> _groups = [];

  @override
  void initState() {
    super.initState();
    _load();
    listenEvents().listen((ev) {
      if (ev is FfiEvent_GroupChanged) _load();
    });
  }

  Future<void> _load() async {
    final local = await getLocalJoinedGroups();
    if (mounted && local.isNotEmpty) {
      setState(() => _groups = local);
    }
    try {
      final list = await getJoinedGroups();
      if (mounted) setState(() => _groups = list);
    } catch (e) {
      if (mounted) showSnack(context, '加载群组失败: $e');
    }
  }

  Future<void> _createGroupDialog() async {
    final nameCtrl = TextEditingController();
    final membersCtrl = TextEditingController();
    final ok = await showDialog<bool>(
      context: context,
      builder: (ctx) => AlertDialog(
        title: const Text('创建群聊'),
        content: Column(
          mainAxisSize: MainAxisSize.min,
          children: [
            TextField(
              controller: nameCtrl,
              decoration: const InputDecoration(labelText: '群名称'),
            ),
            TextField(
              controller: membersCtrl,
              decoration: const InputDecoration(labelText: '成员 userID（逗号分隔）'),
            ),
          ],
        ),
        actions: [
          TextButton(
            onPressed: () => Navigator.pop(ctx, false),
            child: const Text('取消'),
          ),
          TextButton(
            onPressed: () => Navigator.pop(ctx, true),
            child: const Text('创建'),
          ),
        ],
      ),
    );
    if (ok == true && nameCtrl.text.trim().isNotEmpty) {
      final members = membersCtrl.text
          .split(',')
          .map((e) => e.trim())
          .where((e) => e.isNotEmpty)
          .toList();
      await createGroup(
        groupName: nameCtrl.text.trim(),
        faceUrl: '',
        introduction: '',
        notification: '',
        memberUserIds: members,
      );
      await _load();
    }
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(
        title: Text('我的群组 (${_groups.length})'),
        actions: [
          IconButton(
            icon: const Icon(Icons.group_add),
            onPressed: _createGroupDialog,
          ),
        ],
      ),
      body: ListView.builder(
        itemCount: _groups.length,
        itemBuilder: (_, i) {
          final g = _groups[i];
          final title = g.groupName.isNotEmpty ? g.groupName : g.groupId;
          return ListTile(
            leading: buildAvatar(g.faceUrl, title),
            title: Text('$title (${g.memberCount}人)'),
            subtitle: Text('ID: ${g.groupId}'),
            onTap: () => Navigator.push(
              context,
              MaterialPageRoute(
                builder: (_) => ChatPage(
                  conversationId: 'sg_${g.groupId}',
                  peerId: g.groupId,
                  conversationType: 3,
                  title: title,
                ),
              ),
            ),
            trailing: IconButton(
              icon: const Icon(Icons.exit_to_app),
              tooltip: '退群',
              onPressed: () async {
                await quitGroup(groupId: g.groupId);
                await _load();
              },
            ),
          );
        },
      ),
    );
  }
}

/// 5. 个人资料与全局设置页
class ProfilePage extends StatefulWidget {
  const ProfilePage({super.key});

  @override
  State<ProfilePage> createState() => _ProfilePageState();
}

class _ProfilePageState extends State<ProfilePage> {
  FfiUserProfile? _profile;
  final _nickCtrl = TextEditingController();

  @override
  void initState() {
    super.initState();
    _load();
  }

  Future<void> _load() async {
    try {
      final p = await getSelfUserInfo();
      if (mounted) {
        setState(() {
          _profile = p;
          _nickCtrl.text = p.nickname;
        });
      }
    } catch (e) {
      if (mounted) showSnack(context, '加载资料失败: $e');
    }
  }

  @override
  Widget build(BuildContext context) {
    final p = _profile;
    return Scaffold(
      appBar: AppBar(title: const Text('个人资料与设置')),
      body: p == null
          ? const Center(child: CircularProgressIndicator())
          : Padding(
              padding: const EdgeInsets.all(16),
              child: Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [
                  Row(
                    children: [
                      buildAvatar(p.faceUrl, p.nickname),
                      const SizedBox(width: 12),
                      Text('userID: ${p.userId}'),
                    ],
                  ),
                  const SizedBox(height: 16),
                  TextField(
                    controller: _nickCtrl,
                    decoration: const InputDecoration(labelText: '昵称'),
                  ),
                  const SizedBox(height: 12),
                  ElevatedButton(
                    onPressed: () async {
                      await setSelfInfo(nickname: _nickCtrl.text.trim());
                      await _load();
                      if (mounted) showSnack(context, '昵称已更新');
                    },
                    child: const Text('保存昵称'),
                  ),
                  const Divider(height: 32),
                  SwitchListTile(
                    title: const Text('全局消息免打扰'),
                    value: p.globalRecvMsgOpt != 0,
                    onChanged: (v) async {
                      await setGlobalRecvMsgOpt(opt: v ? 2 : 0);
                      await _load();
                    },
                  ),
                ],
              ),
            ),
    );
  }
}
