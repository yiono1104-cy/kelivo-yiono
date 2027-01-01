import 'dart:async';
import 'dart:convert';

import 'package:flutter/foundation.dart';
import 'package:http/http.dart' as http;
import 'package:shared_preferences/shared_preferences.dart';

import '../../models/assistant.dart';
import '../../models/chat_message.dart';
import '../../providers/assistant_provider.dart';
import '../chat/chat_service.dart';

class YionoSyncConfig {
  const YionoSyncConfig({
    this.enabled = false,
    this.baseUrl = '',
    this.bearerToken = '',
    this.conversationKey = '',
    this.boundAssistantId = '',
    this.silentContextEnabled = true,
  });

  final bool enabled;
  final String baseUrl;
  final String bearerToken;
  final String conversationKey;
  final String boundAssistantId;
  final bool silentContextEnabled;

  String get normalizedBaseUrl {
    var raw = baseUrl.trim();
    while (raw.endsWith('/')) {
      raw = raw.substring(0, raw.length - 1);
    }
    return raw;
  }

  bool get isReady =>
      enabled && normalizedBaseUrl.isNotEmpty && bearerToken.trim().isNotEmpty;

  YionoSyncConfig copyWith({
    bool? enabled,
    String? baseUrl,
    String? bearerToken,
    String? conversationKey,
    String? boundAssistantId,
    bool? silentContextEnabled,
  }) {
    return YionoSyncConfig(
      enabled: enabled ?? this.enabled,
      baseUrl: baseUrl ?? this.baseUrl,
      bearerToken: bearerToken ?? this.bearerToken,
      conversationKey: conversationKey ?? this.conversationKey,
      boundAssistantId: boundAssistantId ?? this.boundAssistantId,
      silentContextEnabled: silentContextEnabled ?? this.silentContextEnabled,
    );
  }
}

class YionoSyncPullResult {
  const YionoSyncPullResult({
    required this.ok,
    required this.insertedCount,
    required this.latestSeq,
    required this.message,
  });

  final bool ok;
  final int insertedCount;
  final int latestSeq;
  final String message;
}

class YionoHistoryUploadResult {
  const YionoHistoryUploadResult({
    required this.ok,
    required this.totalCount,
    required this.insertedCount,
    required this.duplicateCount,
    required this.message,
  });

  final bool ok;
  final int totalCount;
  final int insertedCount;
  final int duplicateCount;
  final String message;
}

/// Private cloud sync, strict single-assistant isolation, multi-platform hidden
/// timeline stamping, compression reverse-sync, and tail-only dual-tier recall.
/// Zero hardcoded endpoints, credentials, or personal data.
class YionoCloudSyncService extends ChangeNotifier {
  YionoCloudSyncService._();

  static final YionoCloudSyncService instance = YionoCloudSyncService._();

  static const _kEnabled = 'yiono_cloud_sync_enabled';
  static const _kBaseUrl = 'yiono_cloud_sync_base_url';
  static const _kToken = 'yiono_cloud_sync_bearer_token';
  static const _kConversationKey = 'yiono_cloud_sync_conversation_key';
  static const _kBoundAssistantId = 'yiono_cloud_sync_bound_assistant_id';
  static const _kSilentContext = 'yiono_cloud_sync_silent_context_enabled';
  static const _kSeqPrefix = 'yiono_cloud_sync_seq_';
  static const _kSeenIdsPrefix = 'yiono_cloud_sync_seen_ids_';
  static const _kMessageSources = 'yiono_cloud_sync_message_sources_v1';

  static const Duration _enrichTimeout = Duration(milliseconds: 4000);
  static const Duration _syncTimeout = Duration(seconds: 15);
  static const int _maxPendingQueue = 80;
  static const int _maxSeenIds = 1500;
  static const int _maxStoredSources = 2500;

  YionoSyncConfig _config = const YionoSyncConfig();
  bool _loaded = false;
  bool _pullInFlight = false;
  String? _lastModelId;
  final List<Map<String, dynamic>> _pendingPushQueue = <Map<String, dynamic>>[];
  final Map<String, String> _messageSources = <String, String>{};

  final StreamController<String> _conversationSyncedController =
      StreamController<String>.broadcast();

  YionoSyncConfig get config => _config;
  bool get isLoaded => _loaded;

  /// Emits local conversation ID whenever new remote messages were written to Drift.
  Stream<String> get onConversationSynced =>
      _conversationSyncedController.stream;

  Future<YionoSyncConfig> ensureLoaded() async {
    if (_loaded) return _config;
    final prefs = await SharedPreferences.getInstance();
    _config = YionoSyncConfig(
      enabled: prefs.getBool(_kEnabled) ?? false,
      baseUrl: prefs.getString(_kBaseUrl) ?? '',
      bearerToken: prefs.getString(_kToken) ?? '',
      conversationKey: prefs.getString(_kConversationKey) ?? '',
      boundAssistantId: prefs.getString(_kBoundAssistantId) ?? '',
      silentContextEnabled: prefs.getBool(_kSilentContext) ?? true,
    );
    final rawSources = prefs.getString(_kMessageSources);
    if (rawSources != null && rawSources.isNotEmpty) {
      try {
        final decoded = jsonDecode(rawSources);
        if (decoded is Map) {
          decoded.forEach((k, v) {
            final ks = k?.toString() ?? '';
            final vs = v?.toString() ?? '';
            if (ks.isNotEmpty && vs.isNotEmpty) {
              _messageSources[ks] = vs;
            }
          });
        }
      } catch (_) {}
    }
    _loaded = true;
    notifyListeners();
    return _config;
  }

  Future<void> saveConfig(YionoSyncConfig next) async {
    final prefs = await SharedPreferences.getInstance();
    await prefs.setBool(_kEnabled, next.enabled);
    await prefs.setString(_kBaseUrl, next.baseUrl.trim());
    await prefs.setString(_kToken, next.bearerToken.trim());
    await prefs.setString(_kConversationKey, next.conversationKey.trim());
    await prefs.setString(_kBoundAssistantId, next.boundAssistantId.trim());
    await prefs.setBool(_kSilentContext, next.silentContextEnabled);
    _config = next;
    _loaded = true;
    notifyListeners();
  }

  // ---------- Strict Single-Assistant Lock (Auto-Match yuno / 小诺 / 老公) ----------

  static bool matchesPreferredExclusiveAssistantName(String? name) {
    final lower = (name ?? '').trim().toLowerCase();
    if (lower.isEmpty) return false;
    return lower.contains('yuno') ||
        lower.contains('小诺') ||
        lower.contains('老公');
  }

  /// Resolves and persists the single exclusive `bound_assistant_id` on first run.
  /// Priority: existing valid boundAssistantId -> name contains yuno/小诺/老公
  /// (case-insensitive) -> currentAssistant -> first assistant.
  Future<String?> ensureBoundAssistantResolved(
    AssistantProvider? assistantProvider,
  ) async {
    await ensureLoaded();
    if (assistantProvider == null) {
      final id = _config.boundAssistantId.trim();
      return id.isEmpty ? null : id;
    }
    try {
      await assistantProvider.loaded;
    } catch (_) {}

    final list = assistantProvider.assistants;
    final configured = _config.boundAssistantId.trim();
    if (configured.isNotEmpty) {
      if (list.isEmpty || list.any((a) => a.id == configured)) {
        return configured;
      }
    }

    Assistant? matched;
    for (final a in list) {
      if (matchesPreferredExclusiveAssistantName(a.name)) {
        matched = a;
        break;
      }
    }
    matched ??= assistantProvider.currentAssistant ??
        (list.isNotEmpty ? list.first : null);
    if (matched == null) return null;

    if (matched.id != _config.boundAssistantId) {
      await saveConfig(_config.copyWith(boundAssistantId: matched.id));
    }
    return matched.id;
  }

  /// Strict isolation check: returns true ONLY when assistantId matches the
  /// single locked `bound_assistant_id`. All other assistants are completely isolated.
  bool isBoundAssistant(String? assistantId) {
    final bound = _config.boundAssistantId.trim();
    final candidate = (assistantId ?? '').trim();
    if (bound.isEmpty || candidate.isEmpty) return false;
    return bound == candidate;
  }

  bool isConversationOwnedByBoundAssistant(
    ChatService chatService,
    String? conversationId, {
    String? fallbackAssistantId,
  }) {
    final conv = (conversationId != null && conversationId.isNotEmpty)
        ? chatService.getConversation(conversationId)
        : null;
    final ownerId = conv?.assistantId ?? fallbackAssistantId;
    return isBoundAssistant(ownerId);
  }

  // ---------- Equal Multi-Platform Hidden Stamping (Cache-Safe & Isolate-Safe) ----------

  static String normalizePlatformLabel(String? rawSource) {
    final s = (rawSource ?? '').trim().toLowerCase();
    switch (s) {
      case '':
      case 'kelivo':
        return 'Kelivo';
      case 'qq':
        return 'QQ';
      case 'netease':
        return '网易云';
      case 'proactive':
        return '主动唤醒';
      default:
        return (rawSource ?? 'Kelivo').trim().isEmpty
            ? 'Kelivo'
            : rawSource!.trim();
    }
  }

  String platformLabelForMessage(String messageId) {
    return normalizePlatformLabel(_messageSources[messageId]);
  }

  String formatMessageStamp(ChatMessage message) {
    final dt = message.timestamp.toLocal();
    final y = dt.year.toString().padLeft(4, '0');
    final m = dt.month.toString().padLeft(2, '0');
    final d = dt.day.toString().padLeft(2, '0');
    final hh = dt.hour.toString().padLeft(2, '0');
    final mm = dt.minute.toString().padLeft(2, '0');
    final platform = platformLabelForMessage(message.id);
    return '[$y-$m-$d $hh:$mm · $platform]';
  }

  /// Prepends an immutable hidden `[YYYY-MM-DD HH:MM · 平台]` stamp for LLM history
  /// without ever mutating bubble UI text, preserving 99% Gemini prefix cache.
  String stampContentForModel(ChatMessage message, String content) {
    final trimmed = content.trimLeft();
    if (trimmed.isEmpty) return content;
    if (RegExp(r'^\[\d{4}-\d{2}-\d{2} \d{2}:\d{2} · [^\]]+\]').hasMatch(trimmed)) {
      return content;
    }
    return '${formatMessageStamp(message)} $content';
  }

  Future<void> _rememberMessageSources(Map<String, String> entries) async {
    if (entries.isEmpty) return;
    _messageSources.addAll(entries);
    if (_messageSources.length > _maxStoredSources) {
      final excess = _messageSources.length - _maxStoredSources;
      final keysToRemove = _messageSources.keys.take(excess).toList();
      for (final k in keysToRemove) {
        _messageSources.remove(k);
      }
    }
    try {
      final prefs = await SharedPreferences.getInstance();
      await prefs.setString(_kMessageSources, jsonEncode(_messageSources));
    } catch (_) {}
  }

  Map<String, String> _authHeaders() => <String, String>{
    'Authorization': 'Bearer ${_config.bearerToken.trim()}',
    'Content-Type': 'application/json',
    'Accept': 'application/json',
  };

  String? resolveConversationKey(String? localConversationId) {
    final configured = _config.conversationKey.trim();
    if (configured.isNotEmpty) return configured;
    final local = (localConversationId ?? '').trim();
    return local.isEmpty ? null : local;
  }

  /// Silent pre-send dual-tier memory & live context retrieval (for TAIL-ONLY injection).
  /// Strictly skipped if `assistantId` is NOT the locked `bound_assistant_id`.
  Future<String?> fetchLiveContext({
    required String? conversationId,
    required String? assistantId,
    required String userMessage,
    AssistantProvider? assistantProvider,
    String? modelId,
    List<String>? visibleExternalIds,
    int? visibleWindowSize,
    List<Map<String, String>>? recentContext,
  }) async {
    try {
      await ensureBoundAssistantResolved(assistantProvider);
      if (!_config.isReady || !_config.silentContextEnabled) return null;
      if (!isBoundAssistant(assistantId)) return null;

      final trimmedUser = userMessage.trim();
      if (trimmedUser.isEmpty) return null;
      final convKey = resolveConversationKey(conversationId);
      if (convKey == null) return null;

      final trimmedModel = (modelId ?? '').trim();
      if (trimmedModel.isNotEmpty) {
        _lastModelId = trimmedModel;
      }
      final uri = Uri.parse('${_config.normalizedBaseUrl}/api/context/enrich');
      final response = await http
          .post(
            uri,
            headers: _authHeaders(),
            body: jsonEncode(<String, dynamic>{
              'conversation_key': convKey,
              'user_message': trimmedUser,
              if (trimmedModel.isNotEmpty) 'model_id': trimmedModel,
              if (visibleExternalIds != null && visibleExternalIds.isNotEmpty)
                'visible_external_ids': visibleExternalIds,
              if (visibleWindowSize != null)
                'visible_window_size': visibleWindowSize,
              if (recentContext != null && recentContext.isNotEmpty)
                'recent_context': recentContext,
            }),
          )
          .timeout(_enrichTimeout);

      if (response.statusCode != 200) return null;
      final decoded = jsonDecode(response.body);
      if (decoded is! Map<String, dynamic>) return null;
      final liveContext = (decoded['live_context'] ?? '').toString().trim();
      return liveContext.isEmpty ? null : liveContext;
    } catch (_) {
      return null;
    }
  }

  /// Reverse-sync Kelivo's native context compression snapshot to the server.
  /// Strictly skipped if conversation does NOT belong to `bound_assistant_id`.
  Future<void> pushCompressionSnapshot({
    required ChatService chatService,
    required String conversationId,
    required String summary,
    String? cutoffExternalId,
    DateTime? createdAt,
  }) async {
    try {
      await ensureLoaded();
      if (!_config.isReady) return;
      if (!isConversationOwnedByBoundAssistant(chatService, conversationId)) {
        return;
      }
      final cleanedSummary = summary.trim();
      if (cleanedSummary.isEmpty) return;
      final convKey = resolveConversationKey(conversationId);
      if (convKey == null) return;

      final uri = Uri.parse('${_config.normalizedBaseUrl}/api/sync/compression');
      await http
          .post(
            uri,
            headers: _authHeaders(),
            body: jsonEncode(<String, dynamic>{
              'conversation_key': convKey,
              'summary': cleanedSummary,
              if (cutoffExternalId != null && cutoffExternalId.trim().isNotEmpty)
                'cutoff_external_id': cutoffExternalId.trim(),
              'created_at': (createdAt ?? DateTime.now()).toUtc().toIso8601String(),
            }),
          )
          .timeout(_syncTimeout);
    } catch (e) {
      debugPrint('YionoCloudSync pushCompressionSnapshot skipped: $e');
    }
  }

  /// Push a single user bubble immediately (used in multi-bubble send mode).
  /// Strictly skipped if `assistantId` is NOT the locked `bound_assistant_id`.
  Future<void> pushUserMessage({
    required ChatService chatService,
    required ChatMessage userMessage,
    required String? assistantId,
    AssistantProvider? assistantProvider,
    String? modelId,
  }) async {
    try {
      await ensureBoundAssistantResolved(assistantProvider);
      if (!_config.isReady) return;
      final convId = userMessage.conversationId;
      if (convId.isEmpty || chatService.isTemporaryConversation(convId)) return;
      if (!isConversationOwnedByBoundAssistant(
        chatService,
        convId,
        fallbackAssistantId: assistantId,
      )) {
        return;
      }
      if (userMessage.content.trim().isEmpty) return;
      final convKey = resolveConversationKey(convId);
      if (convKey == null) return;

      final trimmedModel = (modelId ?? '').trim();
      if (trimmedModel.isNotEmpty) {
        _lastModelId = trimmedModel;
      }
      await _enqueueAndFlushPush([_toSyncPayload(convKey, userMessage)]);
    } catch (e) {
      debugPrint('YionoCloudSync pushUserMessage skipped: $e');
    }
  }

  /// Push a completed user(s) + assistant turn silently in background.
  /// Strictly skipped if conversation does NOT belong to `bound_assistant_id`.
  Future<void> pushCompletedTurn({
    required ChatService chatService,
    required ChatMessage assistantMessage,
    AssistantProvider? assistantProvider,
  }) async {
    try {
      await ensureBoundAssistantResolved(assistantProvider);
      if (!_config.isReady) return;
      final convId = assistantMessage.conversationId;
      if (convId.isEmpty || chatService.isTemporaryConversation(convId)) return;
      if (!isConversationOwnedByBoundAssistant(chatService, convId)) return;

      final convKey = resolveConversationKey(convId);
      if (convKey == null) return;

      final recent = await chatService.loadRecentMessages(convId, maxMessages: 12);
      final toPush = <Map<String, dynamic>>[];

      // Include any consecutive preceding user bubbles (from multi-bubble mode)
      // up to the previous assistant message; backend deduplicates idempotently.
      final assistantIdx = recent.lastIndexWhere((m) => m.id == assistantMessage.id);
      final scanEnd = assistantIdx >= 0 ? assistantIdx : recent.length;
      final pendingUsers = <ChatMessage>[];
      for (var i = scanEnd - 1; i >= 0; i--) {
        final msg = recent[i];
        if (msg.role == 'assistant') break;
        if (msg.role == 'user' && msg.content.trim().isNotEmpty) {
          pendingUsers.add(msg);
        }
      }
      for (final u in pendingUsers.reversed) {
        toPush.add(_toSyncPayload(convKey, u));
      }

      final assistantModel = (assistantMessage.modelId ?? '').trim();
      if (assistantModel.isNotEmpty) {
        _lastModelId = assistantModel;
      }
      if (assistantMessage.content.trim().isNotEmpty) {
        toPush.add(_toSyncPayload(convKey, assistantMessage));
      }
      if (toPush.isEmpty) return;

      await _enqueueAndFlushPush(toPush);
    } catch (e) {
      debugPrint('YionoCloudSync pushCompletedTurn skipped: $e');
    }
  }

  /// Delete messages from cloud when deleted or replaced locally.
  /// Strictly skipped if conversation does NOT belong to `bound_assistant_id`.
  Future<void> deleteMessagesFromCloud({
    required ChatService chatService,
    required String conversationId,
    required List<String> externalIds,
    AssistantProvider? assistantProvider,
  }) async {
    try {
      await ensureBoundAssistantResolved(assistantProvider);
      if (!_config.isReady) return;
      if (conversationId.isEmpty ||
          chatService.isTemporaryConversation(conversationId)) {
        return;
      }
      if (!isConversationOwnedByBoundAssistant(chatService, conversationId)) {
        return;
      }
      final cleaned = externalIds
          .map((e) => e.trim())
          .where((e) => e.isNotEmpty)
          .toSet()
          .toList();
      if (cleaned.isEmpty) return;
      final convKey = resolveConversationKey(conversationId);
      if (convKey == null) return;

      final uri = Uri.parse('${_config.normalizedBaseUrl}/api/sync/delete');
      await http
          .post(
            uri,
            headers: _authHeaders(),
            body: jsonEncode(<String, dynamic>{
              'conversation_key': convKey,
              'external_ids': cleaned,
            }),
          )
          .timeout(_syncTimeout);
    } catch (e) {
      debugPrint('YionoCloudSync deleteMessagesFromCloud skipped: $e');
    }
  }

  /// Update message content (and optionally versioned external_id) on cloud in place.
  /// Strictly skipped if conversation does NOT belong to `bound_assistant_id`.
  Future<void> updateMessageOnCloud({
    required ChatService chatService,
    required String conversationId,
    required String externalId,
    required String content,
    String? newExternalId,
    AssistantProvider? assistantProvider,
  }) async {
    try {
      await ensureBoundAssistantResolved(assistantProvider);
      if (!_config.isReady) return;
      if (conversationId.isEmpty ||
          chatService.isTemporaryConversation(conversationId)) {
        return;
      }
      if (!isConversationOwnedByBoundAssistant(chatService, conversationId)) {
        return;
      }
      final cleanedId = externalId.trim();
      if (cleanedId.isEmpty) return;
      final convKey = resolveConversationKey(conversationId);
      if (convKey == null) return;

      final uri = Uri.parse('${_config.normalizedBaseUrl}/api/sync/update');
      await http
          .post(
            uri,
            headers: _authHeaders(),
            body: jsonEncode(<String, dynamic>{
              'conversation_key': convKey,
              'external_id': cleanedId,
              'content': content,
              if (newExternalId != null && newExternalId.trim().isNotEmpty)
                'new_external_id': newExternalId.trim(),
            }),
          )
          .timeout(_syncTimeout);
    } catch (e) {
      debugPrint('YionoCloudSync updateMessageOnCloud skipped: $e');
    }
  }

  Map<String, dynamic> _toSyncPayload(String convKey, ChatMessage msg) {
    final pt = msg.promptTokens ?? 0;
    final ct = msg.completionTokens ?? 0;
    final tt = msg.totalTokens ?? (pt + ct);
    final rawSrc = _messageSources[msg.id] ?? 'kelivo';
    return <String, dynamic>{
      'conversation_key': convKey,
      'external_id': msg.id,
      'role': msg.role,
      'content': msg.content,
      'source': rawSrc,
      'prompt_tokens': pt,
      'completion_tokens': ct,
      'total_tokens': tt,
      'created_at': msg.timestamp.toUtc().toIso8601String(),
    };
  }

  Future<void> _enqueueAndFlushPush(List<Map<String, dynamic>> items) async {
    for (final item in items) {
      final extId = item['external_id']?.toString();
      final alreadyQueued =
          extId != null &&
          _pendingPushQueue.any((q) => q['external_id']?.toString() == extId);
      if (!alreadyQueued) {
        _pendingPushQueue.add(item);
      }
    }
    while (_pendingPushQueue.length > _maxPendingQueue) {
      _pendingPushQueue.removeAt(0);
    }
    await _flushPendingPushQueue();
  }

  Future<void> _flushPendingPushQueue() async {
    if (_pendingPushQueue.isEmpty || !_config.isReady) return;
    final batch = List<Map<String, dynamic>>.from(_pendingPushQueue);
    try {
      final uri = Uri.parse('${_config.normalizedBaseUrl}/api/sync/push');
      final payload = <String, dynamic>{
        'messages': batch,
        if (_lastModelId != null && _lastModelId!.isNotEmpty)
          'model_id': _lastModelId,
      };
      final response = await http
          .post(
            uri,
            headers: _authHeaders(),
            body: jsonEncode(payload),
          )
          .timeout(_syncTimeout);

      if (response.statusCode == 200) {
        final pushedIds = batch
            .map((e) => e['external_id']?.toString())
            .whereType<String>()
            .toSet();
        _pendingPushQueue.removeWhere(
          (e) => pushedIds.contains(e['external_id']?.toString()),
        );
        final byConv = <String, List<String>>{};
        for (final item in batch) {
          final ck = item['conversation_key']?.toString() ?? '';
          final id = item['external_id']?.toString() ?? '';
          if (ck.isNotEmpty && id.isNotEmpty) {
            byConv.putIfAbsent(ck, () => <String>[]).add(id);
          }
        }
        for (final entry in byConv.entries) {
          await _rememberSeenIds(entry.key, entry.value);
        }
      }
    } catch (_) {}
  }

  /// One-click upload of ALL local history messages belonging strictly to
  /// `bound_assistant_id` (100 msgs/batch, idempotent dedup, real timestamps).
  Future<YionoHistoryUploadResult> uploadBoundAssistantHistory({
    required ChatService chatService,
    required AssistantProvider assistantProvider,
    String? fallbackConversationId,
    void Function(int uploaded, int total)? onProgress,
  }) async {
    final boundId = await ensureBoundAssistantResolved(assistantProvider);
    if (!_config.isReady) {
      return const YionoHistoryUploadResult(
        ok: false,
        totalCount: 0,
        insertedCount: 0,
        duplicateCount: 0,
        message: '云端同步未启用或配置不完整',
      );
    }
    if (boundId == null || boundId.isEmpty) {
      return const YionoHistoryUploadResult(
        ok: false,
        totalCount: 0,
        insertedCount: 0,
        duplicateCount: 0,
        message: '未绑定专属助手，请先在上方选择专属绑定助手',
      );
    }

    final boundConvs = chatService
        .getAllConversations()
        .where((c) => c.assistantId == boundId && !chatService.isTemporaryConversation(c.id))
        .toList();
    if (boundConvs.isEmpty) {
      return const YionoHistoryUploadResult(
        ok: true,
        totalCount: 0,
        insertedCount: 0,
        duplicateCount: 0,
        message: '该专属助手暂无本地历史会话',
      );
    }
    boundConvs.sort((a, b) => a.createdAt.compareTo(b.createdAt));

    final targetConvKey = resolveConversationKey(
      fallbackConversationId ?? boundConvs.last.id,
    );
    if (targetConvKey == null) {
      return const YionoHistoryUploadResult(
        ok: false,
        totalCount: 0,
        insertedCount: 0,
        duplicateCount: 0,
        message: '未设置有效的 conversation_key',
      );
    }

    try {
      final valid = <ChatMessage>[];
      for (final conv in boundConvs) {
        final msgs = await chatService.loadMessages(conv.id);
        for (final m in msgs) {
          if ((m.role == 'user' || m.role == 'assistant') &&
              m.content.trim().isNotEmpty) {
            valid.add(m);
          }
        }
      }
      valid.sort((a, b) => a.timestamp.compareTo(b.timestamp));

      if (valid.isEmpty) {
        return const YionoHistoryUploadResult(
          ok: true,
          totalCount: 0,
          insertedCount: 0,
          duplicateCount: 0,
          message: '该专属助手暂无可上传的文本消息',
        );
      }

      const batchSize = 100;
      var totalInserted = 0;
      var totalDuplicates = 0;
      var processed = 0;
      final uri = Uri.parse('${_config.normalizedBaseUrl}/api/sync/push');

      for (var i = 0; i < valid.length; i += batchSize) {
        final end = (i + batchSize > valid.length) ? valid.length : i + batchSize;
        final chunk = valid.sublist(i, end);
        final payloadItems = chunk
            .map((m) => _toSyncPayload(targetConvKey, m))
            .toList();
        final response = await http
            .post(
              uri,
              headers: _authHeaders(),
              body: jsonEncode(<String, dynamic>{
                'conversation_key': targetConvKey,
                'messages': payloadItems,
                if (_lastModelId != null && _lastModelId!.isNotEmpty)
                  'model_id': _lastModelId,
              }),
            )
            .timeout(const Duration(seconds: 25));

        if (response.statusCode != 200) {
          return YionoHistoryUploadResult(
            ok: false,
            totalCount: valid.length,
            insertedCount: totalInserted,
            duplicateCount: totalDuplicates,
            message: '分批上传中断 (HTTP ${response.statusCode})，已处理 $processed/${valid.length}',
          );
        }

        final decoded = jsonDecode(response.body);
        if (decoded is Map<String, dynamic>) {
          totalInserted += (decoded['inserted'] as num?)?.toInt() ?? 0;
          totalDuplicates += (decoded['duplicates'] as num?)?.toInt() ?? 0;
        }
        await _rememberSeenIds(
          targetConvKey,
          chunk.map((m) => m.id).toList(),
        );
        processed = end;
        onProgress?.call(processed, valid.length);
      }

      return YionoHistoryUploadResult(
        ok: true,
        totalCount: valid.length,
        insertedCount: totalInserted,
        duplicateCount: totalDuplicates,
        message:
            '上传完成：共 ${valid.length} 条（${boundConvs.length} 个会话，新增 $totalInserted 条，已去重 $totalDuplicates 条）',
      );
    } catch (e) {
      return YionoHistoryUploadResult(
        ok: false,
        totalCount: 0,
        insertedCount: 0,
        duplicateCount: 0,
        message: '上传失败: $e',
      );
    }
  }

  /// Pull new remote messages strictly into a conversation owned by `bound_assistant_id`.
  Future<YionoSyncPullResult> pullNewMessages({
    required ChatService chatService,
    AssistantProvider? assistantProvider,
    String? fallbackConversationId,
  }) async {
    final boundId = await ensureBoundAssistantResolved(assistantProvider);
    if (!_config.isReady) {
      return const YionoSyncPullResult(
        ok: false,
        insertedCount: 0,
        latestSeq: 0,
        message: '云端同步未启用或配置不完整',
      );
    }
    if (boundId == null || boundId.isEmpty) {
      return const YionoSyncPullResult(
        ok: false,
        insertedCount: 0,
        latestSeq: 0,
        message: '尚未绑定专属助手',
      );
    }
    if (_pullInFlight) {
      return const YionoSyncPullResult(
        ok: true,
        insertedCount: 0,
        latestSeq: 0,
        message: '同步正在进行中',
      );
    }

    final localConvId = _resolveBoundLocalConversationId(
      chatService: chatService,
      boundAssistantId: boundId,
      fallbackConversationId: fallbackConversationId,
    );
    if (localConvId == null || localConvId.isEmpty) {
      return const YionoSyncPullResult(
        ok: false,
        insertedCount: 0,
        latestSeq: 0,
        message: '未找到属于专属绑定助手的本地会话（其余助手已隔离）',
      );
    }
    final convKey = resolveConversationKey(localConvId);
    if (convKey == null) {
      return const YionoSyncPullResult(
        ok: false,
        insertedCount: 0,
        latestSeq: 0,
        message: '未设置有效的 conversation_key',
      );
    }

    _pullInFlight = true;
    try {
      await _flushPendingPushQueue();

      final prefs = await SharedPreferences.getInstance();
      final seqKey = '$_kSeqPrefix$convKey';
      var sinceSeq = prefs.getInt(seqKey) ?? 0;
      final seenIds =
          (prefs.getStringList('$_kSeenIdsPrefix$convKey') ?? const <String>[])
              .toSet();

      final uri = Uri.parse('${_config.normalizedBaseUrl}/api/sync/pull').replace(
        queryParameters: <String, String>{
          'conversation_key': convKey,
          'since_seq': sinceSeq.toString(),
          'limit': '100',
        },
      );

      final response = await http
          .get(uri, headers: _authHeaders())
          .timeout(_syncTimeout);

      if (response.statusCode == 401) {
        return YionoSyncPullResult(
          ok: false,
          insertedCount: 0,
          latestSeq: sinceSeq,
          message: '鉴权失败 (401)，请检查 Bearer Token',
        );
      }
      if (response.statusCode != 200) {
        return YionoSyncPullResult(
          ok: false,
          insertedCount: 0,
          latestSeq: sinceSeq,
          message: '同步接口返回异常状态码: ${response.statusCode}',
        );
      }

      final decoded = jsonDecode(response.body);
      if (decoded is! Map<String, dynamic>) {
        return YionoSyncPullResult(
          ok: false,
          insertedCount: 0,
          latestSeq: sinceSeq,
          message: '服务器返回格式无效',
        );
      }

      final rawList = (decoded['messages'] as List?) ?? const <dynamic>[];
      final incoming = rawList.whereType<Map<String, dynamic>>().toList();
      incoming.sort((a, b) {
        final ta = _parseTimestamp(a['created_at']);
        final tb = _parseTimestamp(b['created_at']);
        final cmp = ta.compareTo(tb);
        if (cmp != 0) return cmp;
        return ((a['seq'] as num?)?.toInt() ?? 0)
            .compareTo((b['seq'] as num?)?.toInt() ?? 0);
      });

      var insertedCount = 0;
      var maxSeq = sinceSeq;
      final newlySeen = <String>[];
      final newSources = <String, String>{};

      for (final item in incoming) {
        final seq = (item['seq'] as num?)?.toInt() ?? 0;
        if (seq > maxSeq) maxSeq = seq;

        final externalId = (item['external_id'] ?? '').toString().trim();
        final localMsgId = externalId.isNotEmpty
            ? externalId
            : 'yiono_sync_${convKey}_$seq';

        final rawSource = (item['source'] ?? 'kelivo').toString().trim();
        if (rawSource.isNotEmpty) {
          newSources[localMsgId] = rawSource;
        }

        final content = (item['content'] ?? '').toString();
        if (content.trim().isEmpty) continue;

        final roleRaw = (item['role'] ?? 'assistant').toString().trim().toLowerCase();
        final role = roleRaw == 'user' ? 'user' : 'assistant';

        if (seenIds.contains(localMsgId)) {
          continue;
        }
        final existingInDb = await chatService.loadMessagesByIds([localMsgId]);
        if (existingInDb.isNotEmpty) {
          seenIds.add(localMsgId);
          newlySeen.add(localMsgId);
          continue;
        }

        final timestamp = _parseTimestamp(item['created_at']).toLocal();
        final pt = (item['prompt_tokens'] as num?)?.toInt();
        final ct = (item['completion_tokens'] as num?)?.toInt();
        final tt = (item['total_tokens'] as num?)?.toInt();

        await chatService.addMessage(
          id: localMsgId,
          conversationId: localConvId,
          role: role,
          content: content,
          timestamp: timestamp,
          promptTokens: (pt != null && pt > 0) ? pt : null,
          completionTokens: (ct != null && ct > 0) ? ct : null,
          totalTokens: (tt != null && tt > 0) ? tt : null,
        );
        insertedCount++;
        seenIds.add(localMsgId);
        newlySeen.add(localMsgId);
      }

      if (newSources.isNotEmpty) {
        await _rememberMessageSources(newSources);
      }
      if (maxSeq > sinceSeq) {
        await prefs.setInt(seqKey, maxSeq);
      }
      if (newlySeen.isNotEmpty) {
        await _rememberSeenIds(convKey, newlySeen);
      }
      if (insertedCount > 0) {
        _conversationSyncedController.add(localConvId);
      }

      return YionoSyncPullResult(
        ok: true,
        insertedCount: insertedCount,
        latestSeq: maxSeq,
        message: insertedCount > 0
            ? '同步成功，已入库 $insertedCount 条新消息 (seq=$maxSeq)'
            : '连接正常，暂无新消息 (seq=$maxSeq)',
      );
    } catch (e) {
      return YionoSyncPullResult(
        ok: false,
        insertedCount: 0,
        latestSeq: 0,
        message: '同步失败: $e',
      );
    } finally {
      _pullInFlight = false;
    }
  }

  /// Strictly resolves ONLY a conversation owned by `boundAssistantId`.
  String? _resolveBoundLocalConversationId({
    required ChatService chatService,
    required String boundAssistantId,
    String? fallbackConversationId,
  }) {
    bool isOwned(String? id) {
      if (id == null || id.isEmpty) return false;
      final c = chatService.getConversation(id);
      return c != null && c.assistantId == boundAssistantId;
    }

    final configured = _config.conversationKey.trim();
    if (isOwned(configured)) return configured;
    if (isOwned(fallbackConversationId)) return fallbackConversationId;
    if (isOwned(chatService.currentConversationId)) {
      return chatService.currentConversationId;
    }

    final owned = chatService
        .getAllConversations()
        .where((c) => c.assistantId == boundAssistantId)
        .toList();
    if (owned.isEmpty) return null;
    owned.sort((a, b) => b.updatedAt.compareTo(a.updatedAt));
    return owned.first.id;
  }

  Future<void> _rememberSeenIds(String convKey, List<String> ids) async {
    if (ids.isEmpty) return;
    final prefs = await SharedPreferences.getInstance();
    final key = '$_kSeenIdsPrefix$convKey';
    final current =
        List<String>.from(prefs.getStringList(key) ?? const <String>[]);
    final set = current.toSet();
    for (final id in ids) {
      if (set.add(id)) {
        current.add(id);
      }
    }
    if (current.length > _maxSeenIds) {
      current.removeRange(0, current.length - _maxSeenIds);
    }
    await prefs.setStringList(key, current);
  }

  static DateTime _parseTimestamp(dynamic raw) {
    if (raw is String && raw.trim().isNotEmpty) {
      final parsed = DateTime.tryParse(raw.trim());
      if (parsed != null) return parsed.toUtc();
    }
    return DateTime.now().toUtc();
  }
}
