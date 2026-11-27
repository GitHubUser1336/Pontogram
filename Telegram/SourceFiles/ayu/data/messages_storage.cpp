// This is the source code of AyuGram for Desktop.
//
// We do not and cannot prevent the use of our code,
// but be respectful and credit the original author.
//
// Copyright @Radolyn, 2026
#include "ayu/data/messages_storage.h"

#include "ayu/data/ayu_database.h"
#include "ayu/utils/ayu_mapper.h"
#include "ayu/utils/telegram_helpers.h"
#include "base/unixtime.h"
#include "data/data_document.h"
#include "data/data_forum_topic.h"
#include "data/data_media_types.h"
#include "data/data_photo.h"
#include "data/data_session.h"
#include "history/history.h"
#include "history/history_item.h"
#include "history/history_item_components.h"
#include "main/main_session.h"

namespace AyuMessages {

namespace {

constexpr auto kDocTypeNone = 0;
constexpr auto kDocTypePhoto = 1;
constexpr auto kDocTypeSticker = 2;
constexpr auto kDocTypeGif = 3;
constexpr auto kDocTypeVoice = 4;
constexpr auto kDocTypeVideoNote = 5;
constexpr auto kDocTypeVideo = 6;
constexpr auto kDocTypeAudio = 7;
constexpr auto kDocTypeFile = 8;
constexpr auto kDocTypeOtherMedia = 9;

int resolveDocumentType(not_null<HistoryItem*> item) {
	const auto media = item->media();
	if (!media) {
		return kDocTypeNone;
	}
	if (media->photo()) {
		return kDocTypePhoto;
	}
	if (const auto document = media->document()) {
		if (document->sticker()) {
			return kDocTypeSticker;
		}
		if (document->isGifv()) {
			return kDocTypeGif;
		}
		if (document->isVoiceMessage()) {
			return kDocTypeVoice;
		}
		if (document->isVideoMessage()) {
			return kDocTypeVideoNote;
		}
		if (document->isVideoFile()) {
			return kDocTypeVideo;
		}
		if (document->isAudioFile()) {
			return kDocTypeAudio;
		}
		return kDocTypeFile;
	}
	return kDocTypeOtherMedia;
}

std::string buildMediaFallbackText(not_null<HistoryItem*> item, int docType) {
	auto summary = item->notificationText().text.trimmed();
	if (!summary.isEmpty()) {
		return summary.toStdString();
	}
	if (const auto media = item->media()) {
		summary = media->notificationText().text.trimmed();
		if (!summary.isEmpty()) {
			return summary.toStdString();
		}
	}
	switch (docType) {
	case kDocTypePhoto: return "[Photo]";
	case kDocTypeSticker: return "[Sticker]";
	case kDocTypeGif: return "[GIF]";
	case kDocTypeVoice: return "[Voice message]";
	case kDocTypeVideoNote: return "[Video message]";
	case kDocTypeVideo: return "[Video]";
	case kDocTypeAudio: return "[Audio]";
	case kDocTypeFile: {
		const auto name = getMediaName(item).trimmed();
		return name.isEmpty()
			? "[File]"
			: ("[File: " + name.toStdString() + "]");
	}
	case kDocTypeOtherMedia: return "[Media]";
	default: return {};
	}
}

} // namespace

template<typename DerivedMessage>
std::vector<AyuMessageBase> convertToBase(const std::vector<DerivedMessage> &messages) {
	std::vector<AyuMessageBase> based;
	based.reserve(messages.size());
	for (const auto &msg : messages) {
		based.push_back(static_cast<AyuMessageBase>(msg));
	}
	return based;
}

void map(not_null<HistoryItem*> item, AyuMessageBase &message) {
	const ID userId = item->history()->owner().session().userId().bare & PeerId::kChatTypeMask;

	message.userId = userId;
	message.dialogId = getDialogIdFromPeer(item->history()->peer);
	message.groupedId = item->groupId().raw();
	message.peerId = item->history()->peer->id.value & PeerId::kChatTypeMask;
	message.fromId = item->from()->id.value & PeerId::kChatTypeMask;
	if (item->topic()) {
		message.topicId = item->topicRootId().bare;
	} else {
		message.topicId = 0;
	}
	message.messageId = item->id.bare;
	message.date = item->date();
	message.flags = AyuMapper::mapItemFlagsToMTPFlags(item);

	if (const auto edited = item->Get<HistoryMessageEdited>()) {
		message.editDate = edited->date;
	} else {
		message.editDate = 0;
	}

	message.views = item->viewsCount();

	if (const auto forwarded = item->Get<HistoryMessageForwarded>()) {
		message.fwdFlags = 1;
		if (forwarded->originalSender) {
			message.fwdFromId = getDialogIdFromPeer(forwarded->originalSender);
			message.fwdName = forwarded->originalSender->name().toStdString();
		} else if (forwarded->originalHiddenSenderInfo) {
			message.fwdFromId = 0;
			message.fwdName = forwarded->originalHiddenSenderInfo->name.toStdString();
		}
		message.fwdDate = forwarded->originalDate;
		message.fwdPostAuthor = forwarded->originalPostAuthor.toStdString();
	} else {
		message.fwdFlags = 0;
		message.fwdFromId = 0;
		message.fwdDate = 0;
	}

	if (const auto msgsigned = item->Get<HistoryMessageSigned>()) {
		message.postAuthor = msgsigned->author.toStdString();
	}

	if (const auto reply = item->Get<HistoryMessageReply>()) {
		message.replyFlags = 1;
		message.replyMessageId = reply->messageId().bare;
		message.replyPeerId = reply->externalPeerId().value & PeerId::kChatTypeMask;
		message.replyTopId = reply->topMessageId().bare;
		message.replyForumTopic = reply->topicPost();
	} else {
		message.replyFlags = 0;
		message.replyMessageId = 0;
		message.replyPeerId = 0;
		message.replyTopId = 0;
		message.replyForumTopic = false;
	}

	message.entityCreateDate = base::unixtime::now();

	auto serializedText = AyuMapper::serializeTextWithEntities(item);
	message.text = std::move(serializedText.first);
	message.textEntities = std::move(serializedText.second);

	message.documentType = resolveDocumentType(item);
	const auto mediaName = getMediaName(item);
	message.mediaPath = mediaName.isEmpty() ? "/" : mediaName.toStdString();
	message.mimeType = getMediaMime(item).toStdString();

	if (message.text.empty() && (message.documentType != kDocTypeNone || item->isService())) {
		message.text = buildMediaFallbackText(item, message.documentType);
	}
}

void addEditedMessage(not_null<HistoryItem *> item) {
	EditedMessage message;
	map(item, message);

	if (message.text.empty() && message.documentType == kDocTypeNone) {
		return;
	}

	AyuDatabase::addEditedMessage(message);
}

std::vector<AyuMessageBase> getEditedMessages(not_null<HistoryItem*> item, ID minId, ID maxId, int totalLimit) {
	const ID userId = item->history()->owner().session().userId().bare & PeerId::kChatTypeMask;
	const auto dialogId = getDialogIdFromPeer(item->history()->peer);
	const auto msgId = item->id.bare;

	return convertToBase(AyuDatabase::getEditedMessages(userId, dialogId, msgId, minId, maxId, totalLimit));
}

bool hasRevisions(not_null<HistoryItem*> item) {
	const ID userId = item->history()->owner().session().userId().bare & PeerId::kChatTypeMask;
	const auto dialogId = getDialogIdFromPeer(item->history()->peer);
	const auto msgId = item->id.bare;

	return AyuDatabase::hasRevisions(userId, dialogId, msgId);
}

void addDeletedMessage(not_null<HistoryItem*> item) {
	DeletedMessage message;
	map(item, message);

	if (message.text.empty() && message.documentType == kDocTypeNone && !item->isService()) {
		return;
	}

	AyuDatabase::addDeletedMessage(message);
}

void addDeletedMessages(const std::vector<not_null<HistoryItem*>> &items) {
	if (items.empty()) {
		return;
	}
	std::vector<DeletedMessage> batch;
	batch.reserve(items.size());
	for (const auto &item : items) {
		if (!isMessageSavable(item)) {
			continue;
		}
		DeletedMessage message;
		map(item, message);
		if (message.text.empty() && message.documentType == kDocTypeNone && !item->isService()) {
			continue;
		}
		batch.push_back(std::move(message));
	}
	AyuDatabase::addDeletedMessagesBatch(batch);
}

std::vector<AyuMessageBase>
getDeletedMessages(not_null<PeerData*> peer, ID topicId, ID minId, ID maxId, int totalLimit, const QString &searchQuery) {
	const ID userId = peer->session().userId().bare & PeerId::kChatTypeMask;
	return convertToBase(
		AyuDatabase::getDeletedMessages(userId, getDialogIdFromPeer(peer), topicId, minId, maxId, totalLimit, searchQuery.toStdString()));
}

bool hasDeletedMessages(not_null<PeerData*> peer, ID topicId) {
	const ID userId = peer->session().userId().bare & PeerId::kChatTypeMask;
	return AyuDatabase::hasDeletedMessages(userId, getDialogIdFromPeer(peer), topicId);
}

void removeDeletedMessage(not_null<HistoryItem*> item) {
	const auto peer = item->history()->peer;
	const ID userId = peer->session().userId().bare & PeerId::kChatTypeMask;
	AyuDatabase::removeDeletedMessage(userId, getDialogIdFromPeer(peer), item->id.bare);
}

void clearDeletedMessages(not_null<PeerData*> peer, ID topicId) {
	const ID userId = peer->session().userId().bare & PeerId::kChatTypeMask;
	AyuDatabase::clearDeletedMessages(userId, getDialogIdFromPeer(peer), topicId);
}

void cacheMessage(not_null<HistoryItem*> item) {
	if (!item->isRegular() || item->isLocal() || item->isDeleted() || !isMessageSavable(item)) {
		return;
	}
	CachedMessage cached;
	map(item, cached);
	if (cached.text.empty() && cached.documentType == kDocTypeNone && !item->isService()) {
		return;
	}
	cached.isChannel = item->history()->peer->isChannel();
	AyuDatabase::cacheMessage(std::move(cached));
}

void cacheMessages(const std::vector<not_null<HistoryItem*>> &items) {
	if (items.empty()) {
		return;
	}
	std::vector<CachedMessage> batch;
	batch.reserve(items.size());
	for (const auto &item : items) {
		if (!item->isRegular() || item->isLocal() || item->isDeleted() || !isMessageSavable(item)) {
			continue;
		}
		CachedMessage cached;
		map(item, cached);
		if (cached.text.empty() && cached.documentType == kDocTypeNone && !item->isService()) {
			continue;
		}
		cached.isChannel = item->history()->peer->isChannel();
		batch.push_back(std::move(cached));
	}
	if (!batch.empty()) {
		AyuDatabase::cacheMessagesBatch(std::move(batch));
	}
}

void promoteDeletedFromCache(not_null<PeerData*> peer, const QVector<MTPint> &ids) {
	if (ids.isEmpty()) {
		return;
	}
	const ID userId = peer->session().userId().bare & PeerId::kChatTypeMask;
	std::vector<int> msgIds;
	msgIds.reserve(ids.size());
	for (const auto &id : ids) {
		if (id.v > 0) {
			msgIds.push_back(id.v);
		}
	}
	AyuDatabase::promoteDeletedFromCache(userId, getDialogIdFromPeer(peer), msgIds);
}

void promoteNonChannelDeletedFromCache(not_null<Main::Session*> session, const QVector<MTPint> &ids) {
	if (ids.isEmpty()) {
		return;
	}
	const ID userId = session->userId().bare & PeerId::kChatTypeMask;
	std::vector<int> msgIds;
	msgIds.reserve(ids.size());
	for (const auto &id : ids) {
		if (id.v > 0) {
			msgIds.push_back(id.v);
		}
	}
	AyuDatabase::promoteNonChannelDeletedFromCache(userId, msgIds);
}

}
