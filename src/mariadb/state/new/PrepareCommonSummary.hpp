#ifndef ULTRAVERSE_PREPARE_COMMON_SUMMARY_HPP
#define ULTRAVERSE_PREPARE_COMMON_SUMMARY_HPP

#include <cstdint>
#include <cstring>
#include <fstream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "ultraverse_state.pb.h"

#include "mariadb/state/StateItem.h"
#include "Transaction.hpp"

namespace ultraverse::state::v2 {

    struct PrepareCommonTxnEntry {
        gid_t gid = 0;
        uint64_t timestamp = 0;
        uint32_t queryCount = 0;
        uint32_t flags = 0; // bit 0: hasKeyColumns
        uint32_t readColOffset = 0;
        uint32_t readColLen = 0;
        uint32_t writeColOffset = 0;
        uint32_t writeColLen = 0;
        uint32_t readRangeOffset = 0;
        uint32_t readRangeLen = 0;
        uint32_t mutatedRangeOffset = 0;
        uint32_t mutatedRangeLen = 0;

        bool hasKeyColumns() const {
            return (flags & 1u) != 0;
        }
        void setHasKeyColumns(bool v) {
            if (v) {
                flags |= 1u;
            } else {
                flags &= ~1u;
            }
        }
    };

    static_assert(std::is_trivially_copyable_v<PrepareCommonTxnEntry>,
                  "PrepareCommonTxnEntry must be trivially copyable for fast flat I/O");

    struct PrepareCommonSummary {
        static constexpr char kMagic[8] = {'U', 'L', 'T', 'P', 'C', '0', '0', '2'};

        std::string dbName;
        std::vector<std::string> columnDict;
        std::vector<std::string> keyColumnDict;
        std::vector<std::pair<uint32_t, StateRange>> rangeDict;

        std::vector<PrepareCommonTxnEntry> txns;
        std::vector<uint32_t> allReadColIds;
        std::vector<uint32_t> allWriteColIds;
        std::vector<uint32_t> allReadRangeIds;
        std::vector<uint32_t> allMutatedRangeIds;

        void save(const std::string &path) const {
            std::ofstream out(path, std::ios::binary);
            if (!out.is_open()) {
                throw std::runtime_error("cannot open prepare-common file for write: " + path);
            }

            auto writePod = [&](const auto &v) {
                out.write(reinterpret_cast<const char *>(&v), sizeof(v));
            };
            auto writeString = [&](const std::string &s) {
                const auto len = static_cast<uint32_t>(s.size());
                writePod(len);
                if (len > 0) {
                    out.write(s.data(), static_cast<std::streamsize>(len));
                }
            };
            auto writeU32Vec = [&](const std::vector<uint32_t> &vec) {
                const auto n = static_cast<uint64_t>(vec.size());
                writePod(n);
                if (n > 0) {
                    out.write(reinterpret_cast<const char *>(vec.data()),
                              static_cast<std::streamsize>(n * sizeof(uint32_t)));
                }
            };

            out.write(kMagic, sizeof(kMagic));
            writeString(dbName);

            const auto colDictSize = static_cast<uint32_t>(columnDict.size());
            writePod(colDictSize);
            for (const auto &s : columnDict) {
                writeString(s);
            }

            const auto keyColDictSize = static_cast<uint32_t>(keyColumnDict.size());
            writePod(keyColDictSize);
            for (const auto &s : keyColumnDict) {
                writeString(s);
            }

            const auto rangeDictSize = static_cast<uint64_t>(rangeDict.size());
            writePod(rangeDictSize);
            for (const auto &entry : rangeDict) {
                writePod(entry.first);
                const StateRange &sr = entry.second;
                const auto *rv = sr.GetRange();
                bool wroteFast = false;
                if (!sr.wildcard() && rv != nullptr && rv->size() == 1) {
                    const auto &r = (*rv)[0];
                    if (!r.begin.IsNone() && !r.end.IsNone() &&
                        r.begin.IsEqual() && r.end.IsEqual() &&
                        !r.begin.IsSubSelect() && !r.end.IsSubSelect() &&
                        r.begin.Type() == r.end.Type() &&
                        r.begin == r.end) {
                        const auto tp = r.begin.Type();
                        if (tp == en_column_data_int) {
                            const uint8_t tag = 1;
                            int64_t v = 0;
                            r.begin.Get(v);
                            writePod(tag);
                            writePod(v);
                            wroteFast = true;
                        } else if (tp == en_column_data_uint) {
                            const uint8_t tag = 2;
                            uint64_t v = 0;
                            r.begin.Get(v);
                            writePod(tag);
                            writePod(v);
                            wroteFast = true;
                        } else if (tp == en_column_data_double) {
                            const uint8_t tag = 3;
                            double v = 0.0;
                            r.begin.Get(v);
                            writePod(tag);
                            writePod(v);
                            wroteFast = true;
                        } else if (tp == en_column_data_string) {
                            const uint8_t tag = 4;
                            std::string v;
                            r.begin.Get(v);
                            writePod(tag);
                            writeString(v);
                            wroteFast = true;
                        }
                    }
                }
                if (!wroteFast) {
                    const uint8_t tag = 0;
                    writePod(tag);
                    ultraverse::state::v2::proto::StateRange protoRange;
                    sr.toProtobuf(&protoRange);
                    std::string bytes;
                    if (!protoRange.SerializeToString(&bytes)) {
                        throw std::runtime_error("failed to serialize StateRange in prepare-common");
                    }
                    writeString(bytes);
                }
            }

            const auto txnCount = static_cast<uint64_t>(txns.size());
            writePod(txnCount);
            if (txnCount > 0) {
                out.write(reinterpret_cast<const char *>(txns.data()),
                          static_cast<std::streamsize>(txnCount * sizeof(PrepareCommonTxnEntry)));
            }

            writeU32Vec(allReadColIds);
            writeU32Vec(allWriteColIds);
            writeU32Vec(allReadRangeIds);
            writeU32Vec(allMutatedRangeIds);

            if (!out.good()) {
                throw std::runtime_error("failed while writing prepare-common file: " + path);
            }
        }

        static PrepareCommonSummary load(const std::string &path) {
            std::ifstream in(path, std::ios::binary);
            if (!in.is_open()) {
                throw std::runtime_error("cannot open prepare-common file for read: " + path);
            }

            char magic[8] = {};
            in.read(magic, sizeof(magic));
            if (!in.good() || std::memcmp(magic, kMagic, sizeof(kMagic)) != 0) {
                throw std::runtime_error("invalid or outdated prepare-common file header (re-run prepare-common): " + path);
            }

            auto readPod = [&](auto &v) {
                in.read(reinterpret_cast<char *>(&v), sizeof(v));
                if (!in.good()) {
                    throw std::runtime_error("unexpected EOF reading prepare-common file: " + path);
                }
            };
            auto readString = [&]() -> std::string {
                uint32_t len = 0;
                readPod(len);
                std::string s(len, '\0');
                if (len > 0) {
                    in.read(s.data(), static_cast<std::streamsize>(len));
                    if (!in.good()) {
                        throw std::runtime_error("unexpected EOF reading string in prepare-common file: " + path);
                    }
                }
                return s;
            };
            auto readU32Vec = [&](std::vector<uint32_t> &vec) {
                uint64_t n = 0;
                readPod(n);
                vec.resize(static_cast<size_t>(n));
                if (n > 0) {
                    in.read(reinterpret_cast<char *>(vec.data()),
                            static_cast<std::streamsize>(n * sizeof(uint32_t)));
                    if (!in.good()) {
                        throw std::runtime_error("unexpected EOF reading u32 array in prepare-common file: " + path);
                    }
                }
            };

            PrepareCommonSummary summary;
            summary.dbName = readString();

            uint32_t colDictSize = 0;
            readPod(colDictSize);
            summary.columnDict.reserve(colDictSize);
            for (uint32_t i = 0; i < colDictSize; i++) {
                summary.columnDict.push_back(readString());
            }

            uint32_t keyColDictSize = 0;
            readPod(keyColDictSize);
            summary.keyColumnDict.reserve(keyColDictSize);
            for (uint32_t i = 0; i < keyColDictSize; i++) {
                summary.keyColumnDict.push_back(readString());
            }

            uint64_t rangeDictSize = 0;
            readPod(rangeDictSize);
            summary.rangeDict.reserve(static_cast<size_t>(rangeDictSize));
            for (uint64_t i = 0; i < rangeDictSize; i++) {
                uint32_t colId = 0;
                uint8_t tag = 0;
                readPod(colId);
                readPod(tag);

                StateRange sr;
                if (tag == 1) {
                    int64_t v = 0;
                    readPod(v);
                    sr.SetValue(StateData(v), true);
                } else if (tag == 2) {
                    uint64_t v = 0;
                    readPod(v);
                    sr.SetValue(StateData(v), true);
                } else if (tag == 3) {
                    double v = 0.0;
                    readPod(v);
                    sr.SetValue(StateData(v), true);
                } else if (tag == 4) {
                    std::string v = readString();
                    sr.SetValue(StateData(v), true);
                } else if (tag == 0) {
                    std::string bytes = readString();
                    ultraverse::state::v2::proto::StateRange protoRange;
                    if (!protoRange.ParseFromString(bytes)) {
                        throw std::runtime_error("failed to parse fallback StateRange protobuf in prepare-common");
                    }
                    sr.fromProtobuf(protoRange);
                } else {
                    throw std::runtime_error("unknown StateRange tag in prepare-common file: " + path);
                }
                summary.rangeDict.emplace_back(colId, std::move(sr));
            }

            uint64_t txnCount = 0;
            readPod(txnCount);
            summary.txns.resize(static_cast<size_t>(txnCount));
            if (txnCount > 0) {
                in.read(reinterpret_cast<char *>(summary.txns.data()),
                        static_cast<std::streamsize>(txnCount * sizeof(PrepareCommonTxnEntry)));
                if (!in.good()) {
                    throw std::runtime_error("unexpected EOF reading txns in prepare-common file: " + path);
                }
            }

            readU32Vec(summary.allReadColIds);
            readU32Vec(summary.allWriteColIds);
            readU32Vec(summary.allReadRangeIds);
            readU32Vec(summary.allMutatedRangeIds);

            return summary;
        }
    };
}

#endif // ULTRAVERSE_PREPARE_COMMON_SUMMARY_HPP
