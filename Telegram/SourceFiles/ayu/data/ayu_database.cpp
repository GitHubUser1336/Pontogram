// This is the source code of AyuGram for Desktop.
//
// We do not and cannot prevent the use of our code,
// but be respectful and credit the original author.
//
// Copyright @Radolyn, 2026
#include "ayu/data/ayu_database.h"

#include "ayu/data/entities.h"
#include "ayu/libs/sqlite/sqlite_orm.h"
#include "base/unixtime.h"
#include "core/core_settings.h"
#include "crl/crl_async.h"

#include <QDir>
#include <QFile>
#include <QFileInfo>

#include <atomic>
#include <map>
#include <mutex>
#include <unordered_set>

using namespace sqlite_orm;

namespace {

std::mutex databaseMutex;
std::mutex cacheQueueMutex;
std::vector<CachedMessage> pendingCacheQueue;
std::atomic<bool> flushScheduled = false;
std::atomic<bool> shuttingDown = false;

QString getDatabaseDir() {
	return cWorkingDir() + u"tdata"_q;
}

QString getDatabasePath() {
	return getDatabaseDir() + u"/ayudata.db"_q;
}

auto createStorage(const std::string &path) {
	return make_storage(
		path,
		make_table<SchemaVersion>(
			"SchemaVersion",
			make_column("id", &SchemaVersion::id, primary_key()),
			make_column("version", &SchemaVersion::version)
		),
		make_index("idx_deleted_message_userId_dialogId_topicId_messageId",
				   column<DeletedMessage>(&DeletedMessage::userId),
				   column<DeletedMessage>(&DeletedMessage::dialogId),
				   column<DeletedMessage>(&DeletedMessage::topicId),
				   column<DeletedMessage>(&DeletedMessage::messageId)),
		make_index("idx_edited_message_userId_dialogId_messageId",
				   column<EditedMessage>(&EditedMessage::userId),
				   column<EditedMessage>(&EditedMessage::dialogId),
				   column<EditedMessage>(&EditedMessage::messageId)),
		make_index("idx_cached_message_userId_dialogId_messageId",
				   column<CachedMessage>(&CachedMessage::userId),
				   column<CachedMessage>(&CachedMessage::dialogId),
				   column<CachedMessage>(&CachedMessage::messageId)),
		make_index("idx_cached_message_userId_messageId",
				   column<CachedMessage>(&CachedMessage::userId),
				   column<CachedMessage>(&CachedMessage::messageId)),
		make_table<DeletedMessage>(
			"DeletedMessage",
			make_column("fakeId", &DeletedMessage::fakeId, primary_key().autoincrement()),
			make_column("userId", &DeletedMessage::userId),
			make_column("dialogId", &DeletedMessage::dialogId),
			make_column("groupedId", &DeletedMessage::groupedId),
			make_column("peerId", &DeletedMessage::peerId),
			make_column("fromId", &DeletedMessage::fromId),
			make_column("topicId", &DeletedMessage::topicId),
			make_column("messageId", &DeletedMessage::messageId),
			make_column("date", &DeletedMessage::date),
			make_column("flags", &DeletedMessage::flags),
			make_column("editDate", &DeletedMessage::editDate),
			make_column("views", &DeletedMessage::views),
			make_column("fwdFlags", &DeletedMessage::fwdFlags),
			make_column("fwdFromId", &DeletedMessage::fwdFromId),
			make_column("fwdName", &DeletedMessage::fwdName),
			make_column("fwdDate", &DeletedMessage::fwdDate),
			make_column("fwdPostAuthor", &DeletedMessage::fwdPostAuthor),
			make_column("replyFlags", &DeletedMessage::replyFlags),
			make_column("replyMessageId", &DeletedMessage::replyMessageId),
			make_column("replyPeerId", &DeletedMessage::replyPeerId),
			make_column("replyTopId", &DeletedMessage::replyTopId),
			make_column("replyForumTopic", &DeletedMessage::replyForumTopic),
			make_column("replySerialized", &DeletedMessage::replySerialized),
			make_column("entityCreateDate", &DeletedMessage::entityCreateDate),
			make_column("text", &DeletedMessage::text),
			make_column("textEntities", &DeletedMessage::textEntities),
			make_column("mediaPath", &DeletedMessage::mediaPath),
			make_column("hqThumbPath", &DeletedMessage::hqThumbPath),
			make_column("documentType", &DeletedMessage::documentType),
			make_column("documentSerialized", &DeletedMessage::documentSerialized),
			make_column("thumbsSerialized", &DeletedMessage::thumbsSerialized),
			make_column("documentAttributesSerialized", &DeletedMessage::documentAttributesSerialized),
			make_column("mimeType", &DeletedMessage::mimeType)
		),
		make_table<EditedMessage>(
			"EditedMessage",
			make_column("fakeId", &EditedMessage::fakeId, primary_key().autoincrement()),
			make_column("userId", &EditedMessage::userId),
			make_column("dialogId", &EditedMessage::dialogId),
			make_column("groupedId", &EditedMessage::groupedId),
			make_column("peerId", &EditedMessage::peerId),
			make_column("fromId", &EditedMessage::fromId),
			make_column("topicId", &EditedMessage::topicId),
			make_column("messageId", &EditedMessage::messageId),
			make_column("date", &EditedMessage::date),
			make_column("flags", &EditedMessage::flags),
			make_column("editDate", &EditedMessage::editDate),
			make_column("views", &EditedMessage::views),
			make_column("fwdFlags", &EditedMessage::fwdFlags),
			make_column("fwdFromId", &EditedMessage::fwdFromId),
			make_column("fwdName", &EditedMessage::fwdName),
			make_column("fwdDate", &EditedMessage::fwdDate),
			make_column("fwdPostAuthor", &EditedMessage::fwdPostAuthor),
			make_column("replyFlags", &EditedMessage::replyFlags),
			make_column("replyMessageId", &EditedMessage::replyMessageId),
			make_column("replyPeerId", &EditedMessage::replyPeerId),
			make_column("replyTopId", &EditedMessage::replyTopId),
			make_column("replyForumTopic", &EditedMessage::replyForumTopic),
			make_column("replySerialized", &EditedMessage::replySerialized),
			make_column("entityCreateDate", &EditedMessage::entityCreateDate),
			make_column("text", &EditedMessage::text),
			make_column("textEntities", &EditedMessage::textEntities),
			make_column("mediaPath", &EditedMessage::mediaPath),
			make_column("hqThumbPath", &EditedMessage::hqThumbPath),
			make_column("documentType", &EditedMessage::documentType),
			make_column("documentSerialized", &EditedMessage::documentSerialized),
			make_column("thumbsSerialized", &EditedMessage::thumbsSerialized),
			make_column("documentAttributesSerialized", &EditedMessage::documentAttributesSerialized),
			make_column("mimeType", &EditedMessage::mimeType)
		),
		make_table<CachedMessage>(
			"CachedMessage",
			make_column("fakeId", &CachedMessage::fakeId, primary_key().autoincrement()),
			make_column("userId", &CachedMessage::userId),
			make_column("dialogId", &CachedMessage::dialogId),
			make_column("groupedId", &CachedMessage::groupedId),
			make_column("peerId", &CachedMessage::peerId),
			make_column("fromId", &CachedMessage::fromId),
			make_column("topicId", &CachedMessage::topicId),
			make_column("messageId", &CachedMessage::messageId),
			make_column("date", &CachedMessage::date),
			make_column("flags", &CachedMessage::flags),
			make_column("editDate", &CachedMessage::editDate),
			make_column("views", &CachedMessage::views),
			make_column("fwdFlags", &CachedMessage::fwdFlags),
			make_column("fwdFromId", &CachedMessage::fwdFromId),
			make_column("fwdName", &CachedMessage::fwdName),
			make_column("fwdDate", &CachedMessage::fwdDate),
			make_column("fwdPostAuthor", &CachedMessage::fwdPostAuthor),
			make_column("replyFlags", &CachedMessage::replyFlags),
			make_column("replyMessageId", &CachedMessage::replyMessageId),
			make_column("replyPeerId", &CachedMessage::replyPeerId),
			make_column("replyTopId", &CachedMessage::replyTopId),
			make_column("replyForumTopic", &CachedMessage::replyForumTopic),
			make_column("replySerialized", &CachedMessage::replySerialized),
			make_column("entityCreateDate", &CachedMessage::entityCreateDate),
			make_column("text", &CachedMessage::text),
			make_column("textEntities", &CachedMessage::textEntities),
			make_column("mediaPath", &CachedMessage::mediaPath),
			make_column("hqThumbPath", &CachedMessage::hqThumbPath),
			make_column("documentType", &CachedMessage::documentType),
			make_column("documentSerialized", &CachedMessage::documentSerialized),
			make_column("thumbsSerialized", &CachedMessage::thumbsSerialized),
			make_column("documentAttributesSerialized", &CachedMessage::documentAttributesSerialized),
			make_column("mimeType", &CachedMessage::mimeType),
			make_column("isChannel", &CachedMessage::isChannel)
		),
		make_table<DeletedDialog>(
			"DeletedDialog",
			make_column("fakeId", &DeletedDialog::fakeId, primary_key().autoincrement()),
			make_column("userId", &DeletedDialog::userId),
			make_column("dialogId", &DeletedDialog::dialogId),
			make_column("peerId", &DeletedDialog::peerId),
			make_column("folderId", &DeletedDialog::folderId),
			make_column("topMessage", &DeletedDialog::topMessage),
			make_column("lastMessageDate", &DeletedDialog::lastMessageDate),
			make_column("flags", &DeletedDialog::flags),
			make_column("entityCreateDate", &DeletedDialog::entityCreateDate)
		),
		make_table<RegexFilter>(
			"RegexFilter",
			make_column("id", &RegexFilter::id, primary_key()),
			make_column("text", &RegexFilter::text),
			make_column("enabled", &RegexFilter::enabled),
			make_column("reversed", &RegexFilter::reversed),
			make_column("caseInsensitive", &RegexFilter::caseInsensitive),
			make_column("dialogId", &RegexFilter::dialogId)
		),
		make_table<RegexFilterGlobalExclusion>(
			"RegexFilterGlobalExclusion",
			make_column("fakeId", &RegexFilterGlobalExclusion::fakeId, primary_key().autoincrement()),
			make_column("dialogId", &RegexFilterGlobalExclusion::dialogId),
			make_column("filterId", &RegexFilterGlobalExclusion::filterId)
		),
		make_table<SpyMessageRead>(
			"SpyMessageRead",
			make_column("fakeId", &SpyMessageRead::fakeId, primary_key().autoincrement()),
			make_column("userId", &SpyMessageRead::userId),
			make_column("dialogId", &SpyMessageRead::dialogId),
			make_column("messageId", &SpyMessageRead::messageId),
			make_column("entityCreateDate", &SpyMessageRead::entityCreateDate)
		),
		make_table<SpyMessageContentsRead>(
			"SpyMessageContentsRead",
			make_column("fakeId", &SpyMessageContentsRead::fakeId, primary_key().autoincrement()),
			make_column("userId", &SpyMessageContentsRead::userId),
			make_column("dialogId", &SpyMessageContentsRead::dialogId),
			make_column("messageId", &SpyMessageContentsRead::messageId),
			make_column("entityCreateDate", &SpyMessageContentsRead::entityCreateDate)
		)
	);
}

using Storage = decltype(createStorage(std::string()));
std::unique_ptr<Storage> storagePtr;

void configureConnection(sqlite3 *db) {
	if (!db) {
		return;
	}
	sqlite3_busy_timeout(db, 5000);
	sqlite3_exec(db, "PRAGMA journal_mode=WAL;", nullptr, nullptr, nullptr);
	sqlite3_exec(db, "PRAGMA synchronous=FULL;", nullptr, nullptr, nullptr);
	sqlite3_exec(db, "PRAGMA wal_autocheckpoint=100;", nullptr, nullptr, nullptr);
	sqlite3_exec(db, "PRAGMA temp_store=MEMORY;", nullptr, nullptr, nullptr);
}

void migrateLegacyRelativeDb(const QString &targetDbPath) {
	const auto legacyDbPath = QFileInfo(u"./tdata/ayudata.db"_q).absoluteFilePath();
	const auto canonicalTargetPath = QFileInfo(targetDbPath).absoluteFilePath();
	if (legacyDbPath == canonicalTargetPath || QFile::exists(canonicalTargetPath)) {
		return;
	}
	if (!QFile::exists(legacyDbPath)) {
		return;
	}
	QFile::copy(legacyDbPath, canonicalTargetPath);
	if (QFile::exists(legacyDbPath + u"-wal"_q)) {
		QFile::copy(legacyDbPath + u"-wal"_q, canonicalTargetPath + u"-wal"_q);
	}
	if (QFile::exists(legacyDbPath + u"-shm"_q)) {
		QFile::copy(legacyDbPath + u"-shm"_q, canonicalTargetPath + u"-shm"_q);
	}
	LOG(("Pontogram DB: migrated legacy database from %1 to %2")
		.arg(legacyDbPath, canonicalTargetPath));
}

bool isDatabaseHealthy(Storage &s) {
	try {
		const auto results = s.pragma.quick_check();
		return !results.empty() && results.front() == "ok";
	} catch (const std::exception &ex) {
		LOG(("Pontogram DB: quick_check failed: %1").arg(ex.what()));
		return false;
	}
}

void copyBaseToDeleted(const AyuMessageBase &src, DeletedMessage &dst, int deletedAt) {
	dst.userId = src.userId;
	dst.dialogId = src.dialogId;
	dst.groupedId = src.groupedId;
	dst.peerId = src.peerId;
	dst.fromId = src.fromId;
	dst.topicId = src.topicId;
	dst.messageId = src.messageId;
	dst.date = src.date;
	dst.flags = src.flags;
	dst.editDate = src.editDate;
	dst.views = src.views;
	dst.fwdFlags = src.fwdFlags;
	dst.fwdFromId = src.fwdFromId;
	dst.fwdName = src.fwdName;
	dst.fwdDate = src.fwdDate;
	dst.fwdPostAuthor = src.fwdPostAuthor;
	dst.postAuthor = src.postAuthor;
	dst.replyFlags = src.replyFlags;
	dst.replyMessageId = src.replyMessageId;
	dst.replyPeerId = src.replyPeerId;
	dst.replyTopId = src.replyTopId;
	dst.replyForumTopic = src.replyForumTopic;
	dst.replySerialized = src.replySerialized;
	dst.replyMarkupSerialized = src.replyMarkupSerialized;
	dst.entityCreateDate = deletedAt;
	dst.text = src.text;
	dst.textEntities = src.textEntities;
	dst.mediaPath = src.mediaPath;
	dst.hqThumbPath = src.hqThumbPath;
	dst.documentType = src.documentType;
	dst.documentSerialized = src.documentSerialized;
	dst.thumbsSerialized = src.thumbsSerialized;
	dst.documentAttributesSerialized = src.documentAttributesSerialized;
	dst.mimeType = src.mimeType;
}

bool insertOrUpdateDeletedUnlocked(Storage &s, const DeletedMessage &message) {
	auto existing = s.get_all<DeletedMessage>(
		where(
			column<DeletedMessage>(&DeletedMessage::userId) == message.userId and
			column<DeletedMessage>(&DeletedMessage::dialogId) == message.dialogId and
			column<DeletedMessage>(&DeletedMessage::messageId) == message.messageId
		),
		limit(1)
	);
	if (existing.empty()) {
		s.insert(message);
		return true;
	}

	auto &row = existing.front();
	const auto shouldEnrich = (row.text.empty() && !message.text.empty())
		|| (row.documentType == 0 && message.documentType != 0)
		|| (row.fwdFlags == 0 && message.fwdFlags != 0)
		|| (row.replyFlags == 0 && message.replyFlags != 0);
	if (shouldEnrich) {
		auto updated = message;
		updated.fakeId = row.fakeId;
		if (updated.text.empty()) {
			updated.text = row.text;
			updated.textEntities = row.textEntities;
		}
		s.update(updated);
		return true;
	}
	return false;
}

void upsertCachedUnlocked(Storage &s, const CachedMessage &message) {
	auto existing = s.get_all<CachedMessage>(
		where(
			column<CachedMessage>(&CachedMessage::userId) == message.userId and
			column<CachedMessage>(&CachedMessage::dialogId) == message.dialogId and
			column<CachedMessage>(&CachedMessage::messageId) == message.messageId
		),
		limit(1)
	);
	if (existing.empty()) {
		s.insert(message);
	} else {
		auto updated = message;
		updated.fakeId = existing.front().fakeId;
		s.update(updated);
	}
}

void scheduleCacheFlush() {
	if (shuttingDown.load()) {
		return;
	}
	bool expected = false;
	if (flushScheduled.compare_exchange_strong(expected, true)) {
		crl::async([] {
			AyuDatabase::flushCachedMessages();
		});
	}
}

} // namespace

namespace AyuMigrations {

void migrateToV1(Storage &s) {
	// drop RegexFilter table as we've added primary_key()
	try {
		s.drop_table_if_exists("RegexFilter");
		LOG(("Migration to V1 successful."));
	} catch (const std::exception &ex) {
		LOG(("Migration to V1 failed: %1").arg(ex.what()));
	}
}

void migrateToV2(Storage &s) {
	// CachedMessage table is created via sync_schema(true); create safety backup before sync.
	LOG(("Migration to V2 (CachedMessage archive) ready."));
}

} // namespace AyuMigrations

void runMigrations(Storage &s) {
	constexpr int kLatestVersion = 2;

	const std::map<int, Fn<void(Storage &)>> migrations = {
		{1, AyuMigrations::migrateToV1},
		{2, AyuMigrations::migrateToV2},
	};

	int currentVersion = 0;
	try {
		if (auto versionRow = s.get_pointer<SchemaVersion>(1)) {
			currentVersion = versionRow->version;
		} else {
			s.insert(SchemaVersion{1, 0});
		}
	} catch (...) {
		LOG(("No SchemaVersion, assuming 0"));
		s.insert(SchemaVersion{1, 0});
	}

	if (currentVersion >= kLatestVersion) {
		LOG(("Pontogram DB is up to date (v%1).").arg(currentVersion));
		return;
	}

	LOG(("Database version: %1. Latest version: %2.").arg(currentVersion).arg(kLatestVersion));

	// Create a live safety snapshot before running migrations so no existing messages are ever lost.
	const auto backupPath = getDatabaseDir()
		+ QString("/ayudata_premigration_v%1_%2.db")
			.arg(currentVersion)
			.arg(base::unixtime::now());
	try {
		s.backup_to(backupPath.toStdString());
	} catch (const std::exception &ex) {
		LOG(("Pontogram DB: pre-migration backup skipped: %1").arg(ex.what()));
	}

	for (int v = currentVersion + 1; v <= kLatestVersion; ++v) {
		if (migrations.contains(v)) {
			try {
				LOG(("Migration for version: %1").arg(v));
				s.begin_transaction();

				migrations.at(v)(s);

				s.update_all(set(c(&SchemaVersion::version) = v), where(c(&SchemaVersion::id) == 1));
				s.commit();
				LOG(("Applied migration for version: %1.").arg(v));
			} catch (const std::exception &ex) {
				try {
					s.rollback();
				} catch (...) {
				}
				LOG(("Failed to apply migration for version %1: %2").arg(v).arg(ex.what()));
				return;
			}
		}
	}
}

namespace AyuDatabase {

void moveCurrentDatabase() {
	const auto time = base::unixtime::now();
	const auto dbPath = getDatabasePath();

	if (QFile::exists(dbPath)) {
		QFile::rename(dbPath, getDatabaseDir() + QString("/ayudata_corrupt_%1.db").arg(time));
	}
	if (QFile::exists(dbPath + u"-shm"_q)) {
		QFile::rename(dbPath + u"-shm"_q, getDatabaseDir() + QString("/ayudata_corrupt_%1.db-shm").arg(time));
	}
	if (QFile::exists(dbPath + u"-wal"_q)) {
		QFile::rename(dbPath + u"-wal"_q, getDatabaseDir() + QString("/ayudata_corrupt_%1.db-wal").arg(time));
	}
}

void initialize() {
	std::lock_guard lock(databaseMutex);
	shuttingDown = false;

	const auto dbDir = getDatabaseDir();
	QDir().mkpath(dbDir);

	const auto dbPath = getDatabasePath();
	migrateLegacyRelativeDb(dbPath);

	auto makeConfiguredStorage = [&] {
		auto s = std::make_unique<Storage>(createStorage(dbPath.toStdString()));
		s->on_open = [](sqlite3 *db) {
			configureConnection(db);
		};
		return s;
	};

	storagePtr = makeConfiguredStorage();

	try {
		storagePtr->open_forever();
		if (QFile::exists(dbPath) && !isDatabaseHealthy(*storagePtr)) {
			LOG(("Pontogram DB: integrity check failed, backing up and recreating DB."));
			storagePtr.reset();
			moveCurrentDatabase();
			storagePtr = makeConfiguredStorage();
			storagePtr->open_forever();
		}

		storagePtr->sync_schema(true);
		runMigrations(*storagePtr);
		storagePtr->sync_schema(true);
	} catch (const std::exception &ex) {
		LOG(("Pontogram DB initialization failed: %1").arg(ex.what()));
		storagePtr.reset();
		moveCurrentDatabase();

		storagePtr = makeConfiguredStorage();
		storagePtr->open_forever();
		storagePtr->sync_schema(true);
		if (!storagePtr->get_pointer<SchemaVersion>(1)) {
			storagePtr->insert(SchemaVersion{1, 2});
		}
	}
}

void checkpoint() {
	flushCachedMessages();
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return;
	}
	try {
		storagePtr->pragma.journal_mode(sqlite_orm::journal_mode::TRUNCATE);
		storagePtr->pragma.journal_mode(sqlite_orm::journal_mode::WAL);
	} catch (const std::exception &ex) {
		LOG(("Pontogram DB checkpoint failed: %1").arg(ex.what()));
	}
}

void shutdown() {
	shuttingDown = true;
	flushCachedMessages();

	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return;
	}
	try {
		storagePtr->pragma.synchronous(2);
		// Ensure WAL is checkpointed into main database file before closing.
		storagePtr->pragma.journal_mode(sqlite_orm::journal_mode::TRUNCATE);
		storagePtr->pragma.journal_mode(sqlite_orm::journal_mode::WAL);
	} catch (const std::exception &ex) {
		LOG(("Pontogram DB shutdown checkpoint failed: %1").arg(ex.what()));
	}
	storagePtr.reset();
}

bool backupTo(const QString &destinationPath) {
	flushCachedMessages();
	std::lock_guard lock(databaseMutex);
	if (!storagePtr || destinationPath.isEmpty()) {
		return false;
	}
	try {
		storagePtr->backup_to(destinationPath.toStdString());
		return true;
	} catch (const std::exception &ex) {
		LOG(("Pontogram DB backup failed: %1").arg(ex.what()));
		return false;
	}
}

void addEditedMessage(const EditedMessage &message) {
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return;
	}
	try {
		storagePtr->begin_transaction();
		storagePtr->insert(message);
		storagePtr->commit();
	} catch (std::exception &ex) {
		try {
			storagePtr->rollback();
		} catch (...) {
		}
		LOG(("Failed to save edited message: %1").arg(ex.what()));
	}
}

std::vector<EditedMessage> getEditedMessages(ID userId, ID dialogId, ID messageId, ID minId, ID maxId, int totalLimit) {
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return {};
	}
	try {
		return storagePtr->get_all<EditedMessage>(
			where(
				column<EditedMessage>(&EditedMessage::userId) == userId and
				column<EditedMessage>(&EditedMessage::dialogId) == dialogId and
				column<EditedMessage>(&EditedMessage::messageId) == messageId and
				(column<EditedMessage>(&EditedMessage::fakeId) > minId or minId == 0) and
				(column<EditedMessage>(&EditedMessage::fakeId) < maxId or maxId == 0)
			),
			order_by(column<EditedMessage>(&EditedMessage::fakeId)).desc(),
			limit(totalLimit)
		);
	} catch (std::exception &ex) {
		LOG(("Failed to get edited messages: %1").arg(ex.what()));
		return {};
	}
}

bool hasRevisions(ID userId, ID dialogId, ID messageId) {
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return false;
	}
	try {
		return !storagePtr->select(
			columns(column<EditedMessage>(&EditedMessage::messageId)),
			where(
				column<EditedMessage>(&EditedMessage::userId) == userId and
				column<EditedMessage>(&EditedMessage::dialogId) == dialogId and
				column<EditedMessage>(&EditedMessage::messageId) == messageId
			),
			limit(1)
		).empty();
	} catch (std::exception &ex) {
		LOG(("Failed to check if message has revisions: %1").arg(ex.what()));
		return false;
	}
}

void addDeletedMessage(const DeletedMessage &message) {
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return;
	}
	try {
		storagePtr->begin_transaction();
		insertOrUpdateDeletedUnlocked(*storagePtr, message);
		storagePtr->commit();
	} catch (std::exception &ex) {
		try {
			storagePtr->rollback();
		} catch (...) {
		}
		LOG(("Failed to save deleted message: %1").arg(ex.what()));
	}
}

void addDeletedMessagesBatch(const std::vector<DeletedMessage> &messages) {
	if (messages.empty()) {
		return;
	}
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return;
	}
	try {
		storagePtr->begin_transaction();
		for (const auto &message : messages) {
			insertOrUpdateDeletedUnlocked(*storagePtr, message);
		}
		storagePtr->commit();
	} catch (std::exception &ex) {
		try {
			storagePtr->rollback();
		} catch (...) {
		}
		LOG(("Failed to save deleted messages batch: %1").arg(ex.what()));
	}
}

std::vector<DeletedMessage> getDeletedMessages(ID userId, ID dialogId, ID topicId, ID minId, ID maxId, int totalLimit, const std::string &searchQuery) {
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return {};
	}
	try {
		if (searchQuery.empty()) {
			return storagePtr->get_all<DeletedMessage>(
				where(
					column<DeletedMessage>(&DeletedMessage::userId) == userId and
					column<DeletedMessage>(&DeletedMessage::dialogId) == dialogId and
					(column<DeletedMessage>(&DeletedMessage::topicId) == topicId or topicId == 0) and
					(column<DeletedMessage>(&DeletedMessage::messageId) > minId or minId == 0) and
					(column<DeletedMessage>(&DeletedMessage::messageId) < maxId or maxId == 0)
				),
				order_by(column<DeletedMessage>(&DeletedMessage::messageId)).desc(),
				limit(totalLimit)
			);
		}

		std::string escaped;
		escaped.reserve(searchQuery.size());
		for (const auto c : searchQuery) {
			if (c == '%' || c == '_' || c == '\\') {
				escaped += '\\';
			}
			escaped += c;
		}
		const auto pattern = "%" + escaped + "%";
		return storagePtr->get_all<DeletedMessage>(
			where(
				column<DeletedMessage>(&DeletedMessage::userId) == userId and
				column<DeletedMessage>(&DeletedMessage::dialogId) == dialogId and
				(column<DeletedMessage>(&DeletedMessage::topicId) == topicId or topicId == 0) and
				(column<DeletedMessage>(&DeletedMessage::messageId) > minId or minId == 0) and
				(column<DeletedMessage>(&DeletedMessage::messageId) < maxId or maxId == 0) and
				(like(column<DeletedMessage>(&DeletedMessage::text), pattern, "\\") or
				 like(column<DeletedMessage>(&DeletedMessage::mediaPath), pattern, "\\") or
				 like(column<DeletedMessage>(&DeletedMessage::fwdName), pattern, "\\"))
			),
			order_by(column<DeletedMessage>(&DeletedMessage::messageId)).desc(),
			limit(totalLimit)
		);
	} catch (std::exception &ex) {
		LOG(("Failed to get deleted messages: %1").arg(ex.what()));
		return {};
	}
}

bool hasDeletedMessages(ID userId, ID dialogId, ID topicId) {
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return false;
	}
	try {
		return !storagePtr->select(
			columns(column<DeletedMessage>(&DeletedMessage::dialogId)),
			where(
				column<DeletedMessage>(&DeletedMessage::userId) == userId and
				column<DeletedMessage>(&DeletedMessage::dialogId) == dialogId and
				(column<DeletedMessage>(&DeletedMessage::topicId) == topicId or topicId == 0)
			),
			limit(1)
		).empty();
	} catch (std::exception &ex) {
		LOG(("Failed to check if dialog has deleted message: %1").arg(ex.what()));
		return false;
	}
}

void removeDeletedMessage(ID userId, ID dialogId, ID messageId) {
	flushCachedMessages();
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return;
	}
	try {
		storagePtr->begin_transaction();
		storagePtr->remove_all<DeletedMessage>(
			where(
				column<DeletedMessage>(&DeletedMessage::userId) == userId and
				column<DeletedMessage>(&DeletedMessage::dialogId) == dialogId and
				column<DeletedMessage>(&DeletedMessage::messageId) == messageId
			)
		);
		storagePtr->remove_all<CachedMessage>(
			where(
				column<CachedMessage>(&CachedMessage::userId) == userId and
				column<CachedMessage>(&CachedMessage::dialogId) == dialogId and
				column<CachedMessage>(&CachedMessage::messageId) == messageId
			)
		);
		storagePtr->commit();
	} catch (std::exception &ex) {
		try {
			storagePtr->rollback();
		} catch (...) {
		}
		LOG(("Failed to remove deleted message: %1").arg(ex.what()));
	}
}

void clearDeletedMessages(ID userId, ID dialogId, ID topicId) {
	flushCachedMessages();
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return;
	}
	try {
		storagePtr->remove_all<DeletedMessage>(
			where(
				column<DeletedMessage>(&DeletedMessage::userId) == userId and
				column<DeletedMessage>(&DeletedMessage::dialogId) == dialogId and
				(column<DeletedMessage>(&DeletedMessage::topicId) == topicId or topicId == 0)
			)
		);
	} catch (std::exception &ex) {
		LOG(("Failed to clear deleted messages: %1").arg(ex.what()));
	}
}

void cacheMessage(CachedMessage message) {
	if (shuttingDown.load()) {
		return;
	}
	{
		std::lock_guard lock(cacheQueueMutex);
		pendingCacheQueue.push_back(std::move(message));
	}
	scheduleCacheFlush();
}

void cacheMessagesBatch(std::vector<CachedMessage> messages) {
	if (messages.empty() || shuttingDown.load()) {
		return;
	}
	{
		std::lock_guard lock(cacheQueueMutex);
		pendingCacheQueue.reserve(pendingCacheQueue.size() + messages.size());
		for (auto &m : messages) {
			pendingCacheQueue.push_back(std::move(m));
		}
	}
	scheduleCacheFlush();
}

void flushCachedMessages() {
	std::vector<CachedMessage> batch;
	{
		std::lock_guard lock(cacheQueueMutex);
		flushScheduled = false;
		if (pendingCacheQueue.empty()) {
			return;
		}
		batch.swap(pendingCacheQueue);
	}

	// Deduplicate within batch, keeping the latest snapshot per (userId, dialogId, messageId).
	std::vector<CachedMessage> deduped;
	deduped.reserve(batch.size());
	std::map<std::tuple<ID, ID, int>, size_t> seen;
	for (auto &msg : batch) {
		const auto key = std::make_tuple(msg.userId, msg.dialogId, msg.messageId);
		const auto it = seen.find(key);
		if (it != seen.end()) {
			deduped[it->second] = std::move(msg);
		} else {
			seen.emplace(key, deduped.size());
			deduped.push_back(std::move(msg));
		}
	}

	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return;
	}
	try {
		storagePtr->begin_transaction();
		for (const auto &msg : deduped) {
			upsertCachedUnlocked(*storagePtr, msg);
		}
		storagePtr->commit();
	} catch (const std::exception &ex) {
		try {
			storagePtr->rollback();
		} catch (...) {
		}
		LOG(("Failed to flush cached messages: %1").arg(ex.what()));
	}
}

void promoteDeletedFromCache(ID userId, ID dialogId, const std::vector<int> &messageIds) {
	if (messageIds.empty()) {
		return;
	}
	flushCachedMessages();

	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return;
	}
	try {
		const auto cached = storagePtr->get_all<CachedMessage>(
			where(
				column<CachedMessage>(&CachedMessage::userId) == userId and
				column<CachedMessage>(&CachedMessage::dialogId) == dialogId and
				in(column<CachedMessage>(&CachedMessage::messageId), messageIds)
			)
		);
		if (cached.empty()) {
			return;
		}
		const auto now = base::unixtime::now();
		storagePtr->begin_transaction();
		for (const auto &c : cached) {
			DeletedMessage dm;
			copyBaseToDeleted(c, dm, now);
			insertOrUpdateDeletedUnlocked(*storagePtr, dm);
		}
		storagePtr->commit();
	} catch (const std::exception &ex) {
		try {
			storagePtr->rollback();
		} catch (...) {
		}
		LOG(("Failed to promote deleted messages from cache: %1").arg(ex.what()));
	}
}

void promoteNonChannelDeletedFromCache(ID userId, const std::vector<int> &messageIds) {
	if (messageIds.empty()) {
		return;
	}
	flushCachedMessages();

	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return;
	}
	try {
		const auto cached = storagePtr->get_all<CachedMessage>(
			where(
				column<CachedMessage>(&CachedMessage::userId) == userId and
				column<CachedMessage>(&CachedMessage::isChannel) == false and
				in(column<CachedMessage>(&CachedMessage::messageId), messageIds)
			)
		);
		if (cached.empty()) {
			return;
		}
		const auto now = base::unixtime::now();
		storagePtr->begin_transaction();
		for (const auto &c : cached) {
			DeletedMessage dm;
			copyBaseToDeleted(c, dm, now);
			insertOrUpdateDeletedUnlocked(*storagePtr, dm);
		}
		storagePtr->commit();
	} catch (const std::exception &ex) {
		try {
			storagePtr->rollback();
		} catch (...) {
		}
		LOG(("Failed to promote non-channel deleted messages from cache: %1").arg(ex.what()));
	}
}

template<typename T>
std::vector<T> getAllT() {
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return {};
	}
	try {
		return storagePtr->get_all<T>();
	} catch (std::exception &ex) {
		LOG(("Failed to get all: %1").arg(ex.what()));
		return {};
	}
}

std::vector<RegexFilter> getAllRegexFilters() {
	return getAllT<RegexFilter>();
}

std::vector<RegexFilterGlobalExclusion> getAllFiltersExclusions() {
	return getAllT<RegexFilterGlobalExclusion>();
}

std::vector<RegexFilter> getExcludedByDialogId(ID dialogId) {
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return {};
	}
	try {
		return storagePtr->get_all<RegexFilter>(
			where(in(&RegexFilter::id,
					 storagePtr->select(columns(&RegexFilterGlobalExclusion::filterId),
										where(is_equal(&RegexFilterGlobalExclusion::dialogId, dialogId))
					 )
			))
		);
	} catch (std::exception &ex) {
		LOG(("Failed to get excluded by dialog id: %1").arg(ex.what()));
		return {};
	}
}

int getCount() {
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return 0;
	}
	try {
		return storagePtr->count<RegexFilter>();
	} catch (std::exception &ex) {
		LOG(("Failed to get count: %1").arg(ex.what()));
		return 0;
	}
}

RegexFilter getById(std::vector<char> id) {
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return {};
	}
	try {
		return storagePtr->get<RegexFilter>(
			where(column<RegexFilter>(&RegexFilter::id) == std::move(id))
		);
	} catch (std::exception &ex) {
		LOG(("Failed to get filters by id: %1").arg(ex.what()));
		return {};
	}
}

std::vector<RegexFilter> getShared() {
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return {};
	}
	try {
		return storagePtr->get_all<RegexFilter>(
			where(is_null(column<RegexFilter>(&RegexFilter::dialogId)))
		);
	} catch (std::exception &ex) {
		LOG(("Failed to get shared filters: %1").arg(ex.what()));
		return {};
	}
}

std::vector<RegexFilter> getByDialogId(ID dialogId) {
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return {};
	}
	try {
		return storagePtr->get_all<RegexFilter>(
			where(column<RegexFilter>(&RegexFilter::dialogId) == dialogId)
		);
	} catch (std::exception &ex) {
		LOG(("Failed to get filters by dialog id: %1").arg(ex.what()));
		return {};
	}
}

void addRegexFilter(const RegexFilter &filter) {
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return;
	}
	try {
		storagePtr->begin_transaction();
		storagePtr->replace(filter); // we're using replace as we set std::vector<char> as primary key
		storagePtr->commit();
	} catch (std::exception &ex) {
		try {
			storagePtr->rollback();
		} catch (...) {
		}
		LOG(("Failed to save regex filter: %1").arg(ex.what()));
	}
}

void addRegexExclusion(const RegexFilterGlobalExclusion &exclusion) {
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return;
	}
	try {
		storagePtr->begin_transaction();
		storagePtr->insert(exclusion);
		storagePtr->commit();
	} catch (std::exception &ex) {
		try {
			storagePtr->rollback();
		} catch (...) {
		}
		LOG(("Failed to save regex filter exclusion: %1").arg(ex.what()));
	}
}

void updateRegexFilter(const RegexFilter &filter) {
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return;
	}
	try {
		storagePtr->update_all(
			set(
				c(&RegexFilter::text) = filter.text,
				c(&RegexFilter::enabled) = filter.enabled,
				c(&RegexFilter::reversed) = filter.reversed,
				c(&RegexFilter::caseInsensitive) = filter.caseInsensitive,
				c(&RegexFilter::dialogId) = filter.dialogId
			),
			where(c(&RegexFilter::id) == filter.id)
		);
	} catch (std::exception &ex) {
		LOG(("Failed to update regex filter: %1").arg(ex.what()));
	}
}

void deleteFilter(const std::vector<char> &id) {
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return;
	}
	try {
		storagePtr->remove_all<RegexFilter>(
			where(column<RegexFilter>(&RegexFilter::id) == id)
		);
	} catch (std::exception &ex) {
		LOG(("Failed to delete regex filter: %1").arg(ex.what()));
	}
}

void deleteExclusionsByFilterId(const std::vector<char> &id) {
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return;
	}
	try {
		storagePtr->remove_all<RegexFilterGlobalExclusion>(
			where(column<RegexFilterGlobalExclusion>(&RegexFilterGlobalExclusion::filterId) == id)
		);
	} catch (std::exception &ex) {
		LOG(("Failed to delete regex filter exclusion by filter id: %1").arg(ex.what()));
	}
}

void deleteExclusion(ID dialogId, std::vector<char> filterId) {
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return;
	}
	try {
		storagePtr->remove_all<RegexFilterGlobalExclusion>(
			where(column<RegexFilterGlobalExclusion>(&RegexFilterGlobalExclusion::filterId) == filterId and
				column<RegexFilterGlobalExclusion>(&RegexFilterGlobalExclusion::dialogId) == dialogId
			)
		);
	} catch (std::exception &ex) {
		LOG(("Failed to delete regex filter exclusion: %1").arg(ex.what()));
	}
}

void deleteAllFilters() {
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return;
	}
	try {
		storagePtr->remove_all<RegexFilter>();
	} catch (std::exception &ex) {
		LOG(("Failed to delete all regex filters: %1").arg(ex.what()));
	}
}

void deleteAllExclusions() {
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return;
	}
	try {
		storagePtr->remove_all<RegexFilterGlobalExclusion>();
	} catch (std::exception &ex) {
		LOG(("Failed to delete all regex filter exclusions: %1").arg(ex.what()));
	}
}

bool hasFilters() {
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return false;
	}
	try {
		return !storagePtr->select(
			columns(column<RegexFilter>(&RegexFilter::id)),
			limit(1)
		).empty();
	} catch (std::exception &ex) {
		LOG(("Failed to check if there's any filters: %1").arg(ex.what()));
		return false;
	}
}

bool hasPerDialogFilters() {
	std::lock_guard lock(databaseMutex);
	if (!storagePtr) {
		return false;
	}
	try {
		return
			!storagePtr->select(
				columns(column<RegexFilter>(&RegexFilter::id)),
				where(is_not_null(column<RegexFilter>(&RegexFilter::dialogId))),
				limit(1)
			).empty() ||
			!storagePtr->select(
				columns(column<RegexFilterGlobalExclusion>(&RegexFilterGlobalExclusion::fakeId)),
				limit(1)
			).empty();
	} catch (std::exception &ex) {
		LOG(("Failed to check if there's any filters: %1").arg(ex.what()));
		return false;
	}
}

}
