import 'package:flutter/material.dart';
import 'package:flutter_rust_bridge/flutter_rust_bridge_for_generated.dart';
import 'src/rust/api.dart';
import 'src/rust/frb_generated.dart';

Future<void> main() async {
  WidgetsFlutterBinding.ensureInitialized();
  await RustLib.init(
    externalLibrary: ExternalLibrary.open(
      '/Users/parker/code/self/openimsdk/openim-sdk-rust/target/debug/libopenim_ffi.dylib',
    ),
  );
  runApp(const MaterialApp(home: ConversationListPage()));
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

  Future<void> _loginAndSync() async {
    await loginAndConnect(
      apiAddr: 'http://127.0.0.1:10002',
      wsAddr: 'ws://127.0.0.1:10001',
      userId: '8214060752',
      dbPath: '/tmp/openim_flutter_test.db',
    );
    listenEvents().listen((ev) async {
      if (ev is FfiEvent_Connected) {
        setState(() => _status = '已连接');
      } else if (ev is FfiEvent_NewMessage) {
        final list = await listConversations();
        if (mounted) setState(() => _convs = list);
      }
    });
    final list = await listConversations();
    setState(() {
      _status = '已连接 (${list.length}个会话)';
      _convs = list;
    });
  }

  Future<void> _openChat(FfiConversation conv) async {
    await markConversationRead(conversationId: conv.conversationId);
    if (!mounted) return;
    await Navigator.push(
      context,
      MaterialPageRoute(
        builder: (_) => ChatPage(
          conversationId: conv.conversationId,
          peerId: conv.peerId,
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
          TextButton(onPressed: _loginAndSync, child: const Text('登录并同步')),
        ],
      ),
      body: ListView.builder(
        itemCount: _convs.length,
        itemBuilder: (_, i) {
          final c = _convs[i];
          return ListTile(
            title: Text('用户 ${c.peerId}'),
            subtitle: Text(c.latestMsg, maxLines: 1, overflow: TextOverflow.ellipsis),
            trailing: c.unreadCount > 0
                ? CircleAvatar(
              radius: 12,
              backgroundColor: Colors.red,
              child: Text('${c.unreadCount}', style: const TextStyle(color: Colors.white, fontSize: 12)),
            )
                : null,
            onTap: () => _openChat(c),
          );
        },
      ),
    );
  }
}

/// 2. 聊天详情页
class ChatPage extends StatefulWidget {
  final String conversationId;
  final String peerId;
  const ChatPage({super.key, required this.conversationId, required this.peerId});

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
      if (ev is FfiEvent_NewMessage && ev.msg.conversationId == widget.conversationId) {
        if (mounted) setState(() => _msgs.insert(0, ev.msg));
      }
    });
  }

  Future<void> _load() async {
    final list = await syncAndList(conversationId: widget.conversationId, limit: 30);
    if (mounted) setState(() => _msgs = list);
  }

  Future<void> _send() async {
    final text = _ctrl.text.trim();
    if (text.isEmpty) return;
    _ctrl.clear();
    await sendText(recvId: widget.peerId, text: text);
    await _load();
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: Text('与 ${widget.peerId} 聊天')),
      body: Column(
        children: [
          Expanded(
            child: ListView.builder(
              reverse: true,
              itemCount: _msgs.length,
              itemBuilder: (_, i) {
                final m = _msgs[i];
                return ListTile(
                  title: Text('${m.sendId} [seq=${m.seq}]'),
                  subtitle: Text(m.content),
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
              ],
            ),
          ),
        ],
      ),
    );
  }
}