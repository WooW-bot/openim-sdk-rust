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
  runApp(const MaterialApp(home: ChatTestPage()));
}

class ChatTestPage extends StatefulWidget {
  const ChatTestPage({super.key});
  @override
  State<ChatTestPage> createState() => _ChatTestPageState();
}

class _ChatTestPageState extends State<ChatTestPage> {
  final _ctrl = TextEditingController();
  List<FfiMessage> _msgs = [];
  String _status = '未连接';

  Future<void> _loginAndSync() async {
    await loginAndConnect(
      apiAddr: 'http://127.0.0.1:10002',
      wsAddr: 'ws://127.0.0.1:10001',
      userId: '8214060752',
      dbPath: '/tmp/openim_flutter_test.db',
    );
    listenEvents().listen((ev) {
      if (ev is FfiEvent_Connected) {
        setState(() => _status = '已连接');
      } else if (ev is FfiEvent_NewMessage) {
        setState(() => _msgs.insert(0, ev.msg));
      }
    });
    final list = await syncAndList(
      conversationId: 'si_1680356923_8214060752',
      limit: 20,
    );
    setState(() {
      _status = '已连接 (同步 ${list.length} 条)';
      _msgs = list;
    });
  }

  Future<void> _send() async {
    final text = _ctrl.text.trim();
    if (text.isEmpty) return;
    _ctrl.clear();
    await sendText(recvId: '1680356923', text: text);
    final list = await syncAndList(
      conversationId: 'si_1680356923_8214060752',
      limit: 20,
    );
    setState(() => _msgs = list);
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(
        title: Text('OpenIM Rust SDK ($_status)'),
        actions: [
          TextButton(onPressed: _loginAndSync, child: const Text('登录并同步')),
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