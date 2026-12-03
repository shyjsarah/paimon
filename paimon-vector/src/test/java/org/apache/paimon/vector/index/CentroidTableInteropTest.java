/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.paimon.vector.index;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.CentroidIndexFile;
import org.apache.paimon.globalindex.CentroidIndexMeta;
import org.apache.paimon.globalindex.GlobalIndexBuilderUtils;
import org.apache.paimon.globalindex.GlobalIndexSingleColumnWriter;
import org.apache.paimon.globalindex.btree.BTreeGlobalIndexerFactory;
import org.apache.paimon.index.DataEvolutionIndexSourceMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.RawVectorSearchSplit;
import org.apache.paimon.table.source.VectorRangeRead;
import org.apache.paimon.table.source.VectorScan;
import org.apache.paimon.table.source.VectorSearchBuilder;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.CompatibilityTestUtils;
import org.apache.paimon.utils.Range;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.apache.paimon.globalindex.btree.BTreeIndexOptions.BTREE_INDEX_FALLBACK_SCAN_MAX_SIZE;
import static org.apache.paimon.predicate.VectorDistanceRange.atMost;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Opens Data Evolution tables and centroid manifests written by paimon-rust. */
class CentroidTableInteropTest {

    @TempDir java.nio.file.Path warehouse;
    private final CountingFileIO fileIO = new CountingFileIO();

    @BeforeEach
    void copyWarehouse() throws IOException {
        CompatibilityTestUtils.unzip("centroid-rust-warehouse.zip", warehouse.toString());
    }

    @Test
    void readsRustManifestAndSingleBitmapAcrossSchemaEvolution() throws Exception {
        Path location = tablePath("centroid_bitmap");
        FileStoreTable table = FileStoreTableFactory.create(fileIO, location);
        List<IndexFileMeta> files = indexFiles(table, "v", "ivf-flat");
        assertThat(files).hasSize(4);

        IndexFileMeta emptyRouter =
                files.stream().filter(CentroidIndexMeta::isEmptyRouter).findFirst().get();
        assertThat(ByteBuffer.wrap(descriptor(emptyRouter)).getInt(10)).isZero();
        assertThat(metric(emptyRouter)).isEqualTo("l2");
        assertThat(fileIO.getFileSize(indexPath(table, emptyRouter))).isZero();
        assertThat(files)
                .filteredOn(file -> CentroidIndexMeta.isRoutingModel(file) && file.fileSize() > 0)
                .singleElement()
                .satisfies(
                        file ->
                                assertThat(ByteBuffer.wrap(descriptor(file)).getInt(10))
                                        .isEqualTo(2));
        assertThat(files)
                .filteredOn(file -> descriptor(file)[9] == 'S')
                .singleElement()
                .satisfies(file -> assertThat(file.rowCount()).isEqualTo(4));
        IndexFileMeta bitmap =
                files.stream().filter(CentroidIndexMeta::isScalarIndex).findFirst().get();
        CentroidIndexFile bitmapFile =
                (CentroidIndexFile)
                        CentroidIndexMeta.file(
                                bitmap, table.store().pathFactory().globalIndexFileFactory());
        assertThat(bitmapFile.fieldId()).isEqualTo(2);
        assertThat(bitmapFile.metadata()).isNotEmpty();
        assertThat(bitmap.globalIndexMeta().extraFieldIds()).containsExactly(2);
        assertThat(DataEvolutionIndexSourceMeta.fromIndexFile(bitmap).sourceSchemaId())
                .isEqualTo(1)
                .isEqualTo(table.schema().id());

        int status = table.rowType().getFieldIndex("status");
        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        // With one candidate, post-filtering the unfiltered hit cannot pass either predicate.
        assertThat(search(table, "v", null, 1)).containsExactly(0);
        assertThat(search(table, "v", predicates.equal(status, 9), 1)).containsExactly(1);
        assertThat(search(table, "v", predicates.isNull(status), 1)).containsExactly(2);
        assertThat(rangeMatches(table, predicates.equal(status, 9), false))
                .isNotEmpty()
                .contains(1L)
                .doesNotContain(0L, 2L);
        assertThat(rangeMatches(table, predicates.isNull(status), false)).containsExactly(2L);

        new FileSystemSchemaManager(fileIO, location)
                .commitChanges(SchemaChange.updateColumnType("status", DataTypes.BIGINT()));
        FileStoreTable evolved = FileStoreTableFactory.create(fileIO, location);
        assertThat(evolved.schema().id()).isGreaterThan(table.schema().id());
        // A compatible result after removing the old Bitmap proves the reader fell back.
        fileIO.delete(indexPath(table, bitmap), false);
        Predicate filter = new PredicateBuilder(evolved.rowType()).equal(status, 9L);
        assertThat(search(evolved, "v", filter, 8)).containsExactly(1);
        assertThat(rangeMatches(evolved, filter, true)).containsExactly(1L);
    }

    @ParameterizedTest
    @CsvSource({"pq,ivf-pq,l2,0,0", "cos,ivf-flat,cosine,2,0", "ip,ivf-flat,inner_product,1,1"})
    void readsRustRouterMetricsAndIvfPqGeometry(
            String column, String type, String distance, int metricCode, long expected)
            throws IOException {
        FileStoreTable table = FileStoreTableFactory.create(fileIO, tablePath("centroid_metrics"));
        List<IndexFileMeta> files = indexFiles(table, column, type);
        IndexFileMeta router =
                files.stream().filter(CentroidIndexMeta::isRoutingModel).findFirst().get();
        assertThat(metric(router)).isEqualTo(distance);
        byte[] nativeRouter = payload(table, router);
        assertThat(new String(nativeRouter, 0, 8, StandardCharsets.US_ASCII)).isEqualTo("PVROUT01");
        assertThat(ByteBuffer.wrap(nativeRouter).order(ByteOrder.LITTLE_ENDIAN).getInt(16))
                .isEqualTo(metricCode);
        List<IndexFileMeta> populated =
                files.stream()
                        .filter(file -> descriptor(file)[9] == 'S' && file.rowCount() > 0)
                        .collect(Collectors.toList());
        assertThat(populated)
                .isNotEmpty()
                .allSatisfy(
                        shard -> {
                            if ("ivf-pq".equals(type)) {
                                assertThat(descriptor(shard)).hasSize(18);
                                assertThat(ByteBuffer.wrap(descriptor(shard)).getInt(14))
                                        .isEqualTo(64);
                            } else {
                                assertThat(descriptor(shard)).hasSize(14);
                            }
                        });
        assertThat(search(table, column, null, 8)).containsExactly(expected);
    }

    @Test
    void cosineRangePrescalesExtremeQueriesBeforeRouting() throws IOException {
        FileStoreTable table = FileStoreTableFactory.create(fileIO, tablePath("centroid_metrics"));
        IndexFileMeta router =
                indexFiles(table, "cos", "ivf-flat").stream()
                        .filter(CentroidIndexMeta::isRoutingModel)
                        .findFirst()
                        .get();
        assertThat(ByteBuffer.wrap(descriptor(router)).getInt(10)).isGreaterThan(1);
        VectorRangeRead read =
                table.newVectorSearchBuilder()
                        .withVectorColumn("cos")
                        .withOption("centroid.nprobe", "1")
                        .newBatchVectorRangeRead(atMost(0.1));
        Map<Integer, List<Long>> hits = new HashMap<>();
        for (VectorRangeRead.Task task : read.plan()) {
            read.searchBatch(
                    task,
                    new float[][] {{1, 0}, {1e-25F, 0}, {1e20F, 0}},
                    (query, ids, scores) -> {
                        List<Long> rows = hits.computeIfAbsent(query, ignored -> new ArrayList<>());
                        for (long id : ids) {
                            rows.add(id);
                        }
                    });
        }
        assertThat(hits).containsOnlyKeys(0, 1, 2);
        assertThat(hits.get(0)).contains(0L);
        assertThat(hits.get(1)).containsExactlyInAnyOrderElementsOf(hits.get(0));
        assertThat(hits.get(2)).containsExactlyInAnyOrderElementsOf(hits.get(0));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void rangeUsesStandaloneBTreeWhenItCoversTheVectorTask(boolean fullCoverage) throws Exception {
        FileStoreTable table = FileStoreTableFactory.create(fileIO, tablePath("centroid_metrics"));
        Range vectorRange = cosineVectorRange(table);
        Range coverage =
                new Range(fullCoverage ? vectorRange.from : vectorRange.from + 1, vectorRange.to);
        commitIdBTree(table, coverage);
        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        int id = table.rowType().getFieldIndex("id");
        Predicate filter = predicates.equal(id, (int) vectorRange.from);
        int opensBeforeSearch = fileIO.dataFileOpens.get();
        assertThat(cosineRangeMatches(table, filter)).containsExactly(vectorRange.from);
        if (fullCoverage) {
            Predicate conjunction =
                    PredicateBuilder.and(filter, predicates.lessOrEqual(id, (int) vectorRange.to));
            assertThat(cosineRangeMatches(table, conjunction)).containsExactly(vectorRange.from);
            assertThat(fileIO.dataFileOpens.get()).isEqualTo(opensBeforeSearch);
        } else {
            assertThat(fileIO.dataFileOpens.get()).isGreaterThan(opensBeforeSearch);
        }
    }

    @Test
    void rangeFallsBackWhenBTreeDeclinesAConjunct() throws Exception {
        FileStoreTable table = FileStoreTableFactory.create(fileIO, tablePath("centroid_metrics"));
        Range range = cosineVectorRange(table);
        commitIdBTree(table, range);
        FileStoreTable noFallbackScan =
                table.copy(
                        Collections.singletonMap(BTREE_INDEX_FALLBACK_SCAN_MAX_SIZE.key(), "0 b"));
        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        int id = table.rowType().getFieldIndex("id");
        Predicate filter =
                PredicateBuilder.and(
                        predicates.equal(id, (int) range.from),
                        predicates.greaterThan(id, (int) range.to));
        assertThat(cosineRangeMatches(noFallbackScan, filter)).isEmpty();
    }

    @Test
    void rangeFallsBackForRowIdPredicatesWithStandaloneBTree() throws Exception {
        FileStoreTable table = FileStoreTableFactory.create(fileIO, tablePath("centroid_metrics"));
        Range range = cosineVectorRange(table);
        commitIdBTree(table, range);
        RowType rowType = SpecialFields.rowTypeWithRowId(table.rowType());
        PredicateBuilder predicates = new PredicateBuilder(rowType);
        Predicate filter =
                PredicateBuilder.and(
                        predicates.greaterOrEqual(rowType.getFieldIndex("id"), (int) range.from),
                        predicates.equal(
                                rowType.getFieldIndex(SpecialFields.ROW_ID.name()), range.from));
        assertThat(cosineRangeMatches(table, filter)).containsExactly(range.from);
    }

    @Test
    void rangeDoesNotScanABTreeCoveringRowsOutsideTheTask() throws Exception {
        FileStoreTable table = FileStoreTableFactory.create(fileIO, tablePath("centroid_metrics"));
        Range range = cosineVectorRange(table);
        long nextRowId = table.snapshotManager().latestSnapshot().nextRowId();
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.write(
                    GenericRow.of(
                            (int) nextRowId, null, new GenericArray(new float[] {1, 0}), null));
            commit.commit(write.prepareCommit());
        }
        commitIdBTree(table, new Range(range.from, nextRowId));

        FileStoreTable indexedOnly =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.VECTOR_INDEX_SEARCH_MODE.key(), "fast"));
        Predicate filter =
                new PredicateBuilder(table.rowType())
                        .equal(table.rowType().getFieldIndex("id"), (int) range.from);
        int opensBeforeSearch = fileIO.dataFileOpens.get();
        int indexOpensBeforeSearch = fileIO.btreeFileOpens.get();
        assertThat(cosineRangeMatches(indexedOnly, filter)).containsExactly(range.from);
        assertThat(fileIO.dataFileOpens.get()).isGreaterThan(opensBeforeSearch);
        assertThat(fileIO.btreeFileOpens.get()).isEqualTo(indexOpensBeforeSearch);
    }

    private static Range cosineVectorRange(FileStoreTable table) {
        return indexFiles(table, "cos", "ivf-flat").stream()
                .filter(CentroidIndexMeta::isRoutingModel)
                .findFirst()
                .get()
                .globalIndexMeta()
                .rowRange();
    }

    private void commitIdBTree(FileStoreTable table, Range coverage) throws Exception {
        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table,
                                BTreeGlobalIndexerFactory.IDENTIFIER,
                                Collections.singletonList(table.rowType().getField("id")),
                                table.coreOptions().toConfiguration());
        for (long rowId = coverage.from; rowId <= coverage.to; rowId++) {
            writer.write((int) rowId, rowId - coverage.from);
        }
        List<IndexFileMeta> scalarFiles =
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        fileIO,
                        table.coreOptions(),
                        coverage,
                        table.rowType().getField("id").id(),
                        BTreeGlobalIndexerFactory.IDENTIFIER,
                        writer.finish());
        scalarFiles.forEach(file -> fileIO.btreeFileNames.add(file.fileName()));
        try (TableCommitImpl commit = table.newCommit("standalone-btree")) {
            commit.commit(
                    Collections.singletonList(
                            new CommitMessageImpl(
                                    BinaryRow.EMPTY_ROW,
                                    0,
                                    null,
                                    DataIncrement.indexIncrement(scalarFiles),
                                    CompactIncrement.emptyIncrement())));
        }
    }

    private static List<Long> cosineRangeMatches(FileStoreTable table, Predicate filter)
            throws IOException {
        VectorRangeRead read =
                table.newVectorSearchBuilder()
                        .withVectorColumn("cos")
                        .withFilter(filter)
                        .newBatchVectorRangeRead(atMost(Float.MAX_VALUE));
        List<Long> hits = new ArrayList<>();
        List<VectorRangeRead.Task> tasks = read.plan();
        assertThat(tasks).hasSize(1);
        read.searchBatch(
                tasks.get(0),
                new float[][] {{1, 0}},
                (query, rowIds, scores) -> {
                    for (long rowId : rowIds) {
                        hits.add(rowId);
                    }
                });
        return hits;
    }

    private Path tablePath(String table) {
        return new Path(warehouse.resolve("test.db").resolve(table).toUri());
    }

    @Test
    void rejectsCommitsThatOnlyDeleteCentroidShards() throws Exception {
        FileStoreTable table = FileStoreTableFactory.create(fileIO, tablePath("centroid_metrics"));
        List<IndexFileMeta> shards =
                indexFiles(table, "cos", "ivf-flat").stream()
                        .filter(file -> !CentroidIndexMeta.isRoutingModel(file))
                        .collect(Collectors.toList());
        assertThat(shards).isNotEmpty();
        CommitMessageImpl delete =
                new CommitMessageImpl(
                        BinaryRow.EMPTY_ROW,
                        0,
                        null,
                        DataIncrement.deleteIndexIncrement(
                                Collections.singletonList(shards.get(0))),
                        CompactIncrement.emptyIncrement());
        try (TableCommitImpl commit = table.newCommit("delete-centroid-shards")) {
            assertThatThrownBy(() -> commit.commit(Collections.singletonList(delete)))
                    .hasStackTraceContaining("Cannot partially delete a centroid index generation");
        }
        assertThat(search(table, "cos", null, 1)).containsExactly(0);
    }

    private static List<IndexFileMeta> indexFiles(
            FileStoreTable table, String column, String type) {
        int id = table.rowType().getField(column).id();
        return table.store().newIndexFileHandler()
                .scan(table.snapshotManager().latestSnapshot(), type).stream()
                .map(IndexManifestEntry::indexFile)
                .filter(file -> file.globalIndexMeta().indexFieldId() == id)
                .collect(Collectors.toList());
    }

    private static byte[] descriptor(IndexFileMeta file) {
        return file.globalIndexMeta().indexMeta();
    }

    private static String metric(IndexFileMeta router) {
        byte[] bytes = descriptor(router);
        return new String(bytes, 14, bytes.length - 14, StandardCharsets.UTF_8);
    }

    private static Path indexPath(FileStoreTable table, IndexFileMeta file) {
        return table.store().pathFactory().globalIndexFileFactory().toPath(file);
    }

    private byte[] payload(FileStoreTable table, IndexFileMeta file) throws IOException {
        byte[] bytes = new byte[Math.toIntExact(file.fileSize())];
        try (DataInputStream input =
                new DataInputStream(fileIO.newInputStream(indexPath(table, file)))) {
            input.readFully(bytes);
        }
        return bytes;
    }

    private List<Long> rangeMatches(FileStoreTable table, Predicate filter, boolean readsData)
            throws IOException {
        VectorRangeRead read =
                table.newVectorSearchBuilder()
                        .withVectorColumn("v")
                        .withFilter(filter)
                        .newBatchVectorRangeRead(atMost(Float.MAX_VALUE));
        List<Long> first = new ArrayList<>();
        List<Long> second = new ArrayList<>();
        int initialOpens = fileIO.dataFileOpens.get();
        for (VectorRangeRead.Task task : read.plan()) {
            for (List<Long> results : Arrays.asList(first, second)) {
                int opensBeforeSearch = fileIO.dataFileOpens.get();
                read.searchBatch(
                        task,
                        new float[][] {{1, 0}},
                        (query, ids, scores) -> {
                            for (long id : ids) {
                                results.add(id);
                            }
                        });
                if (results == second || !readsData) {
                    assertThat(fileIO.dataFileOpens.get()).isEqualTo(opensBeforeSearch);
                }
            }
        }
        if (readsData) {
            assertThat(fileIO.dataFileOpens.get()).isGreaterThan(initialOpens);
        }
        assertThat(first).containsExactlyInAnyOrderElementsOf(second).doesNotHaveDuplicates();
        return first;
    }

    private static long[] search(
            FileStoreTable table, String column, Predicate filter, int candidatesFactor) {
        VectorSearchBuilder query =
                table.newVectorSearchBuilder()
                        .withVectorColumn(column)
                        .withVector(new float[] {1, 0})
                        .withLimit(1)
                        .withOption("centroid.nprobe", "2")
                        .withOption("ivf.nprobe", "64")
                        .withOption(
                                "vector-index.post-filter.candidates-factor",
                                String.valueOf(candidatesFactor));
        if (filter != null) {
            query.withFilter(filter);
        }
        VectorScan.Plan plan = query.newVectorScan().scan();
        assertThat(plan.splits()).noneMatch(RawVectorSearchSplit.class::isInstance);
        return query.newVectorRead().read(plan).results().toArray(1);
    }

    private static final class CountingFileIO extends LocalFileIO {
        private final AtomicInteger dataFileOpens = new AtomicInteger();
        private final Set<String> btreeFileNames = new HashSet<>();
        private final AtomicInteger btreeFileOpens = new AtomicInteger();

        @Override
        public SeekableInputStream newInputStream(Path path) throws IOException {
            if (path.getName().endsWith(".parquet")) {
                dataFileOpens.incrementAndGet();
            }
            if (btreeFileNames.contains(path.getName())) {
                btreeFileOpens.incrementAndGet();
            }
            return super.newInputStream(path);
        }
    }
}
