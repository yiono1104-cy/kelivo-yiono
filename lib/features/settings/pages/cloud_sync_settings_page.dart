import 'package:flutter/material.dart';
import 'package:lucide_icons_flutter/lucide_icons.dart';
import 'package:provider/provider.dart';

import '../../../core/providers/assistant_provider.dart';
import '../../../core/services/chat/chat_service.dart';
import '../../../core/services/sync/yiono_cloud_sync_service.dart';
import '../../../icons/lucide_adapter.dart';
import '../../../shared/widgets/ios_switch.dart';
import '../../../shared/widgets/section_card.dart';

class CloudSyncSettingsPage extends StatefulWidget {
  const CloudSyncSettingsPage({super.key});

  @override
  State<CloudSyncSettingsPage> createState() => _CloudSyncSettingsPageState();
}

class _CloudSyncSettingsPageState extends State<CloudSyncSettingsPage> {
  final TextEditingController _baseUrlCtl = TextEditingController();
  final TextEditingController _tokenCtl = TextEditingController();
  final TextEditingController _convKeyCtl = TextEditingController();

  bool _enabled = false;
  bool _silentContextEnabled = true;
  String _boundAssistantId = '';
  bool _obscureToken = true;
  bool _syncing = false;
  bool _uploadingHistory = false;
  String? _uploadProgressText;
  String? _statusMessage;
  bool? _statusOk;

  @override
  void initState() {
    super.initState();
    _load();
  }

  Future<void> _load() async {
    final assistantProvider = context.read<AssistantProvider>();
    final resolvedBoundId = await YionoCloudSyncService.instance
        .ensureBoundAssistantResolved(assistantProvider);
    final cfg = YionoCloudSyncService.instance.config;
    if (!mounted) return;
    setState(() {
      _enabled = cfg.enabled;
      _silentContextEnabled = cfg.silentContextEnabled;
      _boundAssistantId = resolvedBoundId ?? cfg.boundAssistantId;
      _baseUrlCtl.text = cfg.baseUrl;
      _tokenCtl.text = cfg.bearerToken;
      _convKeyCtl.text = cfg.conversationKey;
    });
  }

  @override
  void dispose() {
    _baseUrlCtl.dispose();
    _tokenCtl.dispose();
    _convKeyCtl.dispose();
    super.dispose();
  }

  Future<void> _persist() async {
    await YionoCloudSyncService.instance.saveConfig(
      YionoSyncConfig(
        enabled: _enabled,
        baseUrl: _baseUrlCtl.text.trim(),
        bearerToken: _tokenCtl.text.trim(),
        conversationKey: _convKeyCtl.text.trim(),
        boundAssistantId: _boundAssistantId.trim(),
        silentContextEnabled: _silentContextEnabled,
      ),
    );
  }

  Future<void> _syncNow() async {
    if (_syncing || _uploadingHistory) return;
    await _persist();
    if (!mounted) return;
    setState(() {
      _syncing = true;
      _statusMessage = null;
      _statusOk = null;
    });

    final chatService = context.read<ChatService>();
    final assistantProvider = context.read<AssistantProvider>();
    final result = await YionoCloudSyncService.instance.pullNewMessages(
      chatService: chatService,
      assistantProvider: assistantProvider,
      fallbackConversationId: chatService.currentConversationId,
    );

    if (!mounted) return;
    setState(() {
      _syncing = false;
      _statusOk = result.ok;
      _statusMessage = result.message;
    });
  }

  Future<void> _uploadHistoryNow() async {
    if (_syncing || _uploadingHistory) return;
    await _persist();
    if (!mounted) return;
    setState(() {
      _uploadingHistory = true;
      _uploadProgressText = '正在读取专属助手本地历史记录...';
      _statusMessage = null;
      _statusOk = null;
    });

    final chatService = context.read<ChatService>();
    final assistantProvider = context.read<AssistantProvider>();
    final result = await YionoCloudSyncService.instance
        .uploadBoundAssistantHistory(
          chatService: chatService,
          assistantProvider: assistantProvider,
          fallbackConversationId: chatService.currentConversationId,
          onProgress: (uploaded, total) {
            if (!mounted) return;
            setState(() {
              _uploadProgressText = '正在分批上传：$uploaded / $total 条';
            });
          },
        );

    if (!mounted) return;
    setState(() {
      _uploadingHistory = false;
      _uploadProgressText = null;
      _statusOk = result.ok;
      _statusMessage = result.message;
    });
  }

  void _fillCurrentConversationId() {
    final chatService = context.read<ChatService>();
    final currentId = chatService.currentConversationId;
    if (currentId != null && currentId.isNotEmpty) {
      _convKeyCtl.text = currentId;
      _persist();
      setState(() {
        _statusOk = true;
        _statusMessage = '已绑定当前会话 ID: $currentId';
      });
    } else {
      setState(() {
        _statusOk = false;
        _statusMessage = '当前暂无活跃会话，请先进入一个聊天窗口';
      });
    }
  }

  @override
  Widget build(BuildContext context) {
    final cs = Theme.of(context).colorScheme;
    final dividerColor = cs.outlineVariant.withValues(alpha: 0.35);
    final assistants = context.watch<AssistantProvider>().assistants;
    final validBoundValue = assistants.any((a) => a.id == _boundAssistantId)
        ? _boundAssistantId
        : (assistants.isNotEmpty ? assistants.first.id : null);

    return Scaffold(
      appBar: AppBar(
        leading: IconButton(
          icon: Icon(Lucide.ArrowLeft, color: cs.onSurface, size: 22),
          onPressed: () async {
            await _persist();
            if (context.mounted) Navigator.of(context).maybePop();
          },
        ),
        title: const Text('云端同步管家'),
      ),
      body: ListView(
        padding: const EdgeInsets.fromLTRB(16, 12, 16, 24),
        children: [
          SectionCard(
            children: [
              Padding(
                padding: const EdgeInsets.symmetric(
                  horizontal: 14,
                  vertical: 10,
                ),
                child: Row(
                  children: [
                    Expanded(
                      child: Column(
                        crossAxisAlignment: CrossAxisAlignment.start,
                        children: [
                          Text(
                            '启用云端同步管家',
                            style: TextStyle(
                              fontSize: 15,
                              fontWeight: FontWeight.w600,
                              color: cs.onSurface,
                            ),
                          ),
                          const SizedBox(height: 2),
                          Text(
                            '全平台统一时间线同步、Token 统计同步与原生压缩反推',
                            style: TextStyle(
                              fontSize: 12,
                              color: cs.onSurfaceVariant,
                            ),
                          ),
                        ],
                      ),
                    ),
                    IosSwitch(
                      value: _enabled,
                      onChanged: (v) async {
                        setState(() => _enabled = v);
                        await _persist();
                      },
                    ),
                  ],
                ),
              ),
              Divider(height: 1, thickness: 0.5, color: dividerColor),
              Padding(
                padding: const EdgeInsets.symmetric(
                  horizontal: 14,
                  vertical: 10,
                ),
                child: Row(
                  children: [
                    Expanded(
                      child: Column(
                        crossAxisAlignment: CrossAxisAlignment.start,
                        children: [
                          Text(
                            '尾部静默注入双档记忆与实时背景',
                            style: TextStyle(
                              fontSize: 15,
                              fontWeight: FontWeight.w600,
                              color: cs.onSurface,
                            ),
                          ),
                          const SizedBox(height: 2),
                          Text(
                            '仅临时附加到本轮末尾（保住 99% 前缀缓存），超时 2.5s 自动跳过',
                            style: TextStyle(
                              fontSize: 12,
                              color: cs.onSurfaceVariant,
                            ),
                          ),
                        ],
                      ),
                    ),
                    IosSwitch(
                      value: _silentContextEnabled,
                      onChanged: (v) async {
                        setState(() => _silentContextEnabled = v);
                        await _persist();
                      },
                    ),
                  ],
                ),
              ),
            ],
          ),
          const SizedBox(height: 14),
          SectionCard(
            children: [
              Padding(
                padding: const EdgeInsets.fromLTRB(14, 12, 14, 12),
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  children: [
                    if (assistants.isNotEmpty) ...[
                      DropdownButtonFormField<String>(
                        value: validBoundValue,
                        isExpanded: true,
                        decoration: const InputDecoration(
                          labelText: '专属绑定助手（其余助手彻底隔离）',
                          helperText:
                              '默认自动匹配名称含 Yuno / 小诺 / 老公 的助手，其余助手完全不触发同步与记忆召回',
                          helperMaxLines: 2,
                          border: OutlineInputBorder(),
                          isDense: true,
                        ),
                        items: assistants
                            .map(
                              (a) => DropdownMenuItem<String>(
                                value: a.id,
                                child: Text(
                                  a.name.trim().isEmpty ? a.id : a.name,
                                  overflow: TextOverflow.ellipsis,
                                ),
                              ),
                            )
                            .toList(),
                        onChanged: (val) async {
                          if (val == null || val.isEmpty) return;
                          setState(() => _boundAssistantId = val);
                          await _persist();
                        },
                      ),
                      const SizedBox(height: 14),
                    ],
                    TextField(
                      controller: _baseUrlCtl,
                      keyboardType: TextInputType.url,
                      decoration: const InputDecoration(
                        labelText: '同步服务器地址 (Base URL)',
                        hintText: 'https://your-sync-hub.example:5353',
                        border: OutlineInputBorder(),
                        isDense: true,
                      ),
                      onChanged: (_) => _persist(),
                    ),
                    const SizedBox(height: 12),
                    TextField(
                      controller: _tokenCtl,
                      obscureText: _obscureToken,
                      decoration: InputDecoration(
                        labelText: '访问密钥 (Bearer Token)',
                        hintText: '与服务器 .env 中的 SYNC_TOKEN 一致',
                        border: const OutlineInputBorder(),
                        isDense: true,
                        suffixIcon: IconButton(
                          icon: Icon(
                            _obscureToken
                                ? LucideIcons.eye
                                : LucideIcons.eyeOff,
                            size: 18,
                          ),
                          onPressed: () {
                            setState(() => _obscureToken = !_obscureToken);
                          },
                        ),
                      ),
                      onChanged: (_) => _persist(),
                    ),
                    const SizedBox(height: 12),
                    Row(
                      children: [
                        Expanded(
                          child: TextField(
                            controller: _convKeyCtl,
                            decoration: const InputDecoration(
                              labelText: '同步会话标识 (conversation_key)',
                              hintText: '留空默认绑定当前会话 ID',
                              border: OutlineInputBorder(),
                              isDense: true,
                            ),
                            onChanged: (_) => _persist(),
                          ),
                        ),
                        const SizedBox(width: 8),
                        OutlinedButton(
                          onPressed: _fillCurrentConversationId,
                          child: const Text('当前会话'),
                        ),
                      ],
                    ),
                  ],
                ),
              ),
            ],
          ),
          const SizedBox(height: 16),
          FilledButton.icon(
            onPressed: (_syncing || _uploadingHistory) ? null : _syncNow,
            icon: _syncing
                ? const SizedBox(
                    width: 16,
                    height: 16,
                    child: CircularProgressIndicator(strokeWidth: 2),
                  )
                : const Icon(Lucide.RefreshCw, size: 18),
            label: Text(_syncing ? '正在同步...' : '立即同步并测试连接'),
          ),
          const SizedBox(height: 10),
          OutlinedButton.icon(
            onPressed: (_syncing || _uploadingHistory)
                ? null
                : _uploadHistoryNow,
            icon: _uploadingHistory
                ? const SizedBox(
                    width: 16,
                    height: 16,
                    child: CircularProgressIndicator(strokeWidth: 2),
                  )
                : const Icon(LucideIcons.upload, size: 18),
            label: Text(
              _uploadingHistory
                  ? (_uploadProgressText ?? '正在分批上传...')
                  : '一键上传专属助手历史原文',
            ),
          ),
          if (_statusMessage != null) ...[
            const SizedBox(height: 12),
            Container(
              padding: const EdgeInsets.all(12),
              decoration: BoxDecoration(
                color: (_statusOk == true
                        ? cs.primaryContainer
                        : cs.errorContainer)
                    .withValues(alpha: 0.45),
                borderRadius: BorderRadius.circular(10),
              ),
              child: Text(
                _statusMessage!,
                style: TextStyle(
                  fontSize: 13,
                  color: _statusOk == true
                      ? cs.onPrimaryContainer
                      : cs.onErrorContainer,
                ),
              ),
            ),
          ],
          const SizedBox(height: 16),
          Text(
            '说明：仅专属绑定助手参与云端同步与柏宝书双档记忆召回，其余助手彻底隔离。聊天发送默认支持连发多气泡（有内容时仅上屏不呼叫模型，空输入框再点发送即可呼叫回复）。',
            style: TextStyle(fontSize: 12, color: cs.onSurfaceVariant),
          ),
        ],
      ),
    );
  }
}
