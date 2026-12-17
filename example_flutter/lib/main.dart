import 'dart:convert';

import 'package:file_selector/file_selector.dart';
import 'package:flutter/material.dart';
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

String formatMsgPreview(int contentType, String rawContent) {
  Map<String, dynamic>? tryJson() {
    try {
      final decoded = jsonDecode(rawContent);
      return decoded is Map<String, dynamic> ? decoded : null;
    } catch (_) {
      return null;
    }
  }

  switch (contentType) {
    case 101:
      return (tryJson()?['content'] as String?) ?? rawContent;
    case 102:
      return '[图片]';
    case 103:
      return '[语音]';
    case 104:
      return '[视频]';
    case 105:
      return '[文件]';
    case 106:
      return (tryJson()?['text'] as String?) ?? '[@消息]';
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
      final map = tryJson();
      if (map != null) {
        if (map['content'] is String) return map['content'] as String;
        if (map.containsKey('detail')) return '[系统通知]';
      }
      return rawContent;
  }
}

String? extractPictureUrl(String rawContent) {
  try {
    final map = jsonDecode(rawContent);
    if (map is Map<String, dynamic>) {
      return (map['snapshotPicture']?['url'] ??
          map['bigPicture']?['url'] ??
          map['sourcePicture']?['url'])
      as String?;
    }
  } catch (_) {}
  return null;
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

  Future<void> _loginAndSync() async {
    await loginAndConnect(
      apiAddr: 'http://127.0.0.1:10002',
      wsAddr: 'ws://127.0.0.1:10001',
      userId: '8214060752',
      dbPath: '/tmp/openim_flutter_test.db',
    );
    listenEvents().listen((ev) async {
      if (ev is FfiEvent_Connected) {
        if (mounted) setState(() => _status = '已连接');
      } else if (ev is FfiEvent_NewMessage) {
        final list = await listConversations();
        if (mounted) setState(() => _convs = list);
      }
    });
    final list = await listConversations();
    setState(() {
      _loggedIn = true;
      _status = '已连接 (${list.length}个会话)';
      _convs = list;
    });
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
    final list = await listConversations();
    if (mounted) setState(() => _convs = list);
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(
        title: Text('会话列表 ($_status)'),
        actions: [
          if (_loggedIn)
            TextButton(
              onPressed: () {
                Navigator.push(
                  context,
                  MaterialPageRoute(builder: (_) => const FriendListPage()),
                );
              },
              child: const Text('好友'),
            ),
          if (_loggedIn)
            TextButton(
              onPressed: () {
                Navigator.push(
                  context,
                  MaterialPageRoute(builder: (_) => const GroupListPage()),
                );
              },
              child: const Text('群组'),
            ),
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
            leading: buildAvatar(c.peerFaceUrl, displayName),
            title: Text(displayName),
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
          );
        },
      ),
    );
  }
}

/// 2. 好友列表页
class FriendListPage extends StatefulWidget {
  const FriendListPage({super.key});

  @override
  State<FriendListPage> createState() => _FriendListPageState();
}

class _FriendListPageState extends State<FriendListPage> {
  List<FfiFriend> _friends = [];

  @override
  void initState() {
    super.initState();
    _load();
  }

  Future<void> _load() async {
    final list = await getFriendList();
    if (mounted) setState(() => _friends = list);
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: Text('好友列表 (${_friends.length})')),
      body: ListView.builder(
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
          );
        },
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

  @override
  void initState() {
    super.initState();
    _load();
    listenEvents().listen((ev) {
      if (ev is FfiEvent_NewMessage &&
          ev.msg.conversationId == widget.conversationId) {
        if (mounted) setState(() => _msgs.insert(0, ev.msg));
      } else if (ev is FfiEvent_MsgRevoked &&
          ev.conversationId == widget.conversationId) {
        _load();
      }
    });
  }

  Future<void> _load() async {
    final list = await syncAndList(
      conversationId: widget.conversationId,
      limit: 30,
    );
    if (mounted) setState(() => _msgs = list);
  }

  Future<void> _send() async {
    final text = _ctrl.text.trim();
    if (text.isEmpty) return;
    _ctrl.clear();
    if (widget.conversationType == 3) {
      await sendGroupText(groupId: widget.peerId, text: text);
    } else {
      await sendText(recvId: widget.peerId, text: text);
    }
    await _load();
  }

  Future<void> _revoke(FfiMessage m) async {
    try {
      await revokeMessage(conversationId: widget.conversationId, seq: m.seq);
      await _load();
    } catch (e) {
      if (mounted) {
        ScaffoldMessenger.of(
          context,
        ).showSnackBar(SnackBar(content: Text('撤回失败: $e')));
      }
    }
  }

  Future<void> _sendImage() async {
    const typeGroup = XTypeGroup(
      label: 'images',
      extensions: ['png', 'jpg', 'jpeg', 'gif', 'webp'],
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
      if (mounted) {
        ScaffoldMessenger.of(context).showSnackBar(
          SnackBar(content: Text('发送图片失败: $e')),
        );
      }
    }
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: Text(widget.title)),
      body: Column(
        children: [
          Expanded(
            child: ListView.builder(
              reverse: true,
              itemCount: _msgs.length,
              itemBuilder: (_, i) {
                final m = _msgs[i];
                final text = formatMsgPreview(m.contentType, m.content);
                if (m.contentType >= 1000) {
                  return Padding(
                    padding: const EdgeInsets.symmetric(vertical: 6),
                    child: Center(
                      child: Text(
                        text,
                        style: const TextStyle(
                          color: Colors.grey,
                          fontSize: 12,
                        ),
                      ),
                    ),
                  );
                }

                final picUrl = m.contentType == 102
                    ? extractPictureUrl(m.content)
                    : null;
                return ListTile(
                  title: Text('${m.sendId} [seq=${m.seq}]'),
                  subtitle: picUrl != null && picUrl.isNotEmpty
                      ? Align(
                          alignment: Alignment.centerLeft,
                          child: Image.network(
                            picUrl,
                            width: 180,
                            fit: BoxFit.cover,
                          ),
                        )
                      : Text(text),
                  onLongPress: () => showDialog(
                    context: context,
                    builder: (ctx) => AlertDialog(
                      title: const Text('撤回消息'),
                      content: const Text('确定要撤回这条消息吗？'),
                      actions: [
                        TextButton(
                          onPressed: () => Navigator.pop(ctx),
                          child: const Text('取消'),
                        ),
                        TextButton(
                          onPressed: () {
                            Navigator.pop(ctx);
                            _revoke(m);
                          },
                          child: const Text('撤回'),
                        ),
                      ],
                    ),
                  ),
                );
              },
            ),
          ),
          Padding(
            padding: const EdgeInsets.all(8),
            child: Row(
              children: [
                Expanded(child: TextField(controller: _ctrl)),
                ElevatedButton(onPressed: _send, child: const Text('发送')),
                IconButton(icon: const Icon(Icons.image), onPressed: _sendImage),
              ],
            ),
          ),
        ],
      ),
    );
  }
}

/// 2.5 群列表页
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
  }

  Future<void> _load() async {
    final list = await getJoinedGroups();
    if (mounted) setState(() => _groups = list);
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: Text('我的群组 (${_groups.length})')),
      body: ListView.builder(
        itemCount: _groups.length,
        itemBuilder: (_, i) {
          final g = _groups[i];
          final title = g.groupName.isNotEmpty ? g.groupName : g.groupId;
          return ListTile(
            leading: buildAvatar(g.faceUrl, title),
            title: Text('$title (${g.memberCount}人)'),
            subtitle: Text('ID: ${g.groupId}'),
            onTap: () {
              Navigator.push(
                context,
                MaterialPageRoute(
                  builder: (_) => ChatPage(
                    conversationId: 'sg_${g.groupId}',
                    peerId: g.groupId,
                    conversationType: 3,
                    title: title,
                  ),
                ),
              );
            },
          );
        },
      ),
    );
  }
}
