package cn.edu.hust.session;

import cn.edu.hust.conf.ConfigurationManager;
import cn.edu.hust.constant.Constants;
import cn.edu.hust.dao.TaskDao;
import cn.edu.hust.dao.factory.DaoFactory;
import cn.edu.hust.domain.*;
import cn.edu.hust.mockData.MockData;
import cn.edu.hust.util.*;
import com.alibaba.fastjson.JSONObject;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.Optional;
import org.apache.spark.api.java.function.*;
import org.apache.spark.sql.*;
import org.apache.spark.storage.StorageLevel;
import scala.Tuple2;

import java.util.*;

public class UserVisitAnalyze {
    public static void main(String[] args) {
        args = new String[]{"1"};
        
        SparkConf conf = new SparkConf()
                .setAppName(Constants.APP_NAME_SESSION)
                .setMaster("local[3]");
        JavaSparkContext sc = new JavaSparkContext(conf);
        SparkSession spark = SparkSession.builder().config(conf).getOrCreate();
        
        mock(sc, spark);
        
        TaskDao dao = DaoFactory.getTaskDao();
        Long taskId = ParamUtils.getTaskIdFromArgs(args);
        Task task = dao.findTaskById(taskId);
        JSONObject jsonObject = JSONObject.parseObject(task.getTaskParam());
        
        JavaRDD<Row> sessionRangeDate = getActionRDD(spark, jsonObject);
        JavaPairRDD<String, Row> sessionInfoPairRDD = getSessonInfoPairRDD(sessionRangeDate);
        sessionInfoPairRDD.persist(StorageLevel.DISK_ONLY());
        
        JavaPairRDD<String, String> sesssionAggregateInfoRDD = aggregateBySessionId(spark, sessionInfoPairRDD);
        
        final SessionAggrStatAccumulator sessionAggrStatAccumulator = new SessionAggrStatAccumulator();
        sc.sc().register(sessionAggrStatAccumulator, "sessionAggrStatAccumulator");
        
        JavaPairRDD<String, String> filteredSessionRDD = filterSessionAndAggrStat(sesssionAggregateInfoRDD, jsonObject, sessionAggrStatAccumulator);
        filteredSessionRDD.persist(StorageLevel.DISK_ONLY());
        
        JavaPairRDD<String, Row> commonFullClickInfoRDD = getFilterFullInfoRDD(filteredSessionRDD, sessionInfoPairRDD);
        commonFullClickInfoRDD.persist(StorageLevel.DISK_ONLY());
        
        randomExtractSession(taskId, filteredSessionRDD, sessionInfoPairRDD);
        
        calculateAndPersist(sessionAggrStatAccumulator.value(), taskId);
        
        List<Tuple2<CategorySortKey, String>> top10CategoryIds = getTop10Category(taskId, commonFullClickInfoRDD);
        
        getTop10Session(sc, taskId, sessionInfoPairRDD, top10CategoryIds);
        
        spark.stop();
        sc.close();
    }

    private static void mock(JavaSparkContext sc, SparkSession spark) {
        boolean local = ConfigurationManager.getBoolean(Constants.SPARK_LOCAL);
        if (local) {
            MockData.mock(sc, spark);
        }
    }

    private static JavaRDD<Row> getActionRDD(SparkSession spark, JSONObject taskParam) {
        final String startTime = ParamUtils.getParam(taskParam, Constants.PARAM_STARTTIME);
        final String endTime = ParamUtils.getParam(taskParam, Constants.PARAM_ENDTIME);
        return MockData.getUserVisitActionRDD().filter(row -> {
            String date = row.getString(0);
            return date.compareTo(startTime) >= 0 && date.compareTo(endTime) <= 0;
        });
    }

    private static JavaPairRDD<String, Row> getSessonInfoPairRDD(JavaRDD<Row> sessionRangeDate) {
        return sessionRangeDate.mapToPair(row -> new Tuple2<>(row.getString(2), row));
    }

    private static JavaPairRDD<String, String> aggregateBySessionId(SparkSession spark, JavaPairRDD<String, Row> sessionInfoPairRDD) {
        JavaPairRDD<String, Iterable<Row>> sessionActionGrouped = sessionInfoPairRDD.groupByKey();

        JavaPairRDD<Long, String> sessionPartInfoRDD = sessionActionGrouped.mapToPair(tuple -> {
            String sessionId = tuple._1;
            Iterable<Row> rows = tuple._2;
            StringBuffer searchKeywords = new StringBuffer();
            StringBuffer clickCategoryIds = new StringBuffer();
            Long userId = null;
            Date startTime = null;
            Date endTime = null;
            int stepLength = 0;

            for (Row row : rows) {
                if (userId == null) userId = row.getLong(1);
                String searchKeyword = row.isNullAt(5) ? null : row.getString(5);
                Long clickCategoryId = row.isNullAt(6) ? null : row.getLong(6);

                if (StringUtils.isNotEmpty(searchKeyword)) {
                    if (!searchKeywords.toString().contains(searchKeyword)) {
                        searchKeywords.append(searchKeyword + ",");
                    }
                }

                if (clickCategoryId != null) {
                    if (!clickCategoryIds.toString().contains(String.valueOf(clickCategoryId))) {
                        clickCategoryIds.append(String.valueOf(clickCategoryId) + ",");
                    }
                }

                Date actionTime = DateUtils.parseTime(row.getString(4));
                if (startTime == null) startTime = actionTime;
                if (endTime == null) endTime = actionTime;
                if (actionTime.before(startTime)) startTime = actionTime;
                if (actionTime.after(endTime)) endTime = actionTime;
                stepLength++;
            }

            Long visitLength = (endTime.getTime() - startTime.getTime()) / 1000;
            String searchKeywordsInfo = StringUtils.trimComma(searchKeywords.toString());
            String clickCategoryIdsInfo = StringUtils.trimComma(clickCategoryIds.toString());

            String info = Constants.FIELD_SESSIONID + "=" + sessionId + "|"
                    + Constants.FIELD_SERACH_KEYWORDS + "=" + searchKeywordsInfo + "|"
                    + Constants.FIELD_CLICK_CATEGORYIDS + "=" + clickCategoryIdsInfo + "|"
                    + Constants.FIELD_VISIT_LENGTH + "=" + visitLength + "|"
                    + Constants.FIELD_STEP_LENGTH + "=" + stepLength + "|"
                    + Constants.FIELD_START_TIME + "=" + DateUtils.formatTime(startTime);

            return new Tuple2<>(userId, info);
        });

        JavaRDD<Row> userInfoRDD = MockData.getUserInfoRDD();
        JavaPairRDD<Long, Row> userInfoPariRDD = userInfoRDD.mapToPair(row -> new Tuple2<>(row.getLong(0), row));
        
        JavaPairRDD<Long, Tuple2<String, Row>> tuple2JavaPairRDD = sessionPartInfoRDD.join(userInfoPariRDD);

        JavaPairRDD<String, String> sessionInfo = tuple2JavaPairRDD.mapToPair(tuple -> {
            String sessionPartInfo = tuple._2._1;
            Row userInfo = tuple._2._2;

            int age = userInfo.getInt(3);
            String professional = userInfo.getString(4);
            String city = userInfo.getString(5);
            String sex = userInfo.getString(6);

            String fullInfo = sessionPartInfo + "|" + Constants.FIELD_AGE + "=" + age + "|"
                    + Constants.FIELD_PROFESSIONAL + "=" + professional + "|"
                    + Constants.FIELD_CITY + "=" + city + "|"
                    + Constants.FIELD_SEX + "=" + sex;

            String session = StringUtils.getFieldFromConcatString(sessionPartInfo, "\\|", Constants.FIELD_SESSIONID);
            return new Tuple2<>(session, fullInfo);
        });

        return sessionInfo;
    }

    private static JavaPairRDD<String, String> filterSessionAndAggrStat(JavaPairRDD<String, String> sessionInfoRDD, 
            final JSONObject taskParam, final SessionAggrStatAccumulator sessionAggrStatAccumulator) {
        
        String startAge = ParamUtils.getParam(taskParam, Constants.PARAM_STARTAGE);
        String endAge = ParamUtils.getParam(taskParam, Constants.PARAM_ENDAGE);
        String professionals = ParamUtils.getParam(taskParam, Constants.PARAM_PROFESSONALS);
        String cities = ParamUtils.getParam(taskParam, Constants.PARAM_CIYTIES);
        String sex = ParamUtils.getParam(taskParam, Constants.PARAM_SEX);
        String keyWords = ParamUtils.getParam(taskParam, Constants.PARAM_SERACH_KEYWORDS);
        String categoryIds = ParamUtils.getParam(taskParam, Constants.PARAM_CLICK_CATEGORYIDS);

        String _paramter = (startAge != null ? Constants.PARAM_STARTAGE + "=" + startAge + "|" : "")
                + (endAge != null ? Constants.PARAM_ENDAGE + "=" + endAge + "|" : "")
                + (professionals != null ? Constants.PARAM_PROFESSONALS + "=" + professionals + "|" : "")
                + (cities != null ? Constants.PARAM_CIYTIES + "=" + cities + "|" : "")
                + (sex != null ? Constants.PARAM_SEX + "=" + sex + "|" : "")
                + (keyWords != null ? Constants.PARAM_SERACH_KEYWORDS + "=" + keyWords + "|" : "")
                + (categoryIds != null ? Constants.PARAM_CLICK_CATEGORYIDS + "=" + categoryIds + "|" : "");

        if (_paramter.endsWith("|")) {
            _paramter = _paramter.substring(0, _paramter.length() - 1);
        }

        final String paramter = _paramter;

        return sessionInfoRDD.filter(tuple -> {
            String sessionInfo = tuple._2;

            if (!ValidUtils.between(sessionInfo, Constants.FIELD_AGE, paramter, Constants.PARAM_STARTAGE, Constants.PARAM_ENDAGE)) {
                return false;
            }
            if (!ValidUtils.in(sessionInfo, Constants.FIELD_PROFESSIONAL, paramter, Constants.PARAM_PROFESSONALS)) {
                return false;
            }
            if (!ValidUtils.in(sessionInfo, Constants.FIELD_CITY, paramter, Constants.PARAM_CIYTIES)) {
                return false;
            }
            if (!ValidUtils.equal(sessionInfo, Constants.FIELD_SEX, paramter, Constants.PARAM_SEX)) {
                return false;
            }

            sessionAggrStatAccumulator.add(Constants.SESSION_COUNT);

            Long visitLength = Long.valueOf(StringUtils.getFieldFromConcatString(sessionInfo, "\\|", Constants.FIELD_VISIT_LENGTH));
            Long stepLength = Long.valueOf(StringUtils.getFieldFromConcatString(sessionInfo, "\\|", Constants.FIELD_STEP_LENGTH));

            if (visitLength >= 1 && visitLength <= 3) sessionAggrStatAccumulator.add(Constants.TIME_PERIOD_1s_3s);
            else if (visitLength >= 4 && visitLength <= 6) sessionAggrStatAccumulator.add(Constants.TIME_PERIOD_4s_6s);
            else if (visitLength >= 7 && visitLength <= 9) sessionAggrStatAccumulator.add(Constants.TIME_PERIOD_7s_9s);
            else if (visitLength >= 10 && visitLength <= 30) sessionAggrStatAccumulator.add(Constants.TIME_PERIOD_10s_30s);
            else if (visitLength > 30 && visitLength <= 60) sessionAggrStatAccumulator.add(Constants.TIME_PERIOD_30s_60s);
            else if (visitLength > 60 && visitLength <= 180) sessionAggrStatAccumulator.add(Constants.TIME_PERIOD_1m_3m);
            else if (visitLength > 180 && visitLength <= 600) sessionAggrStatAccumulator.add(Constants.TIME_PERIOD_3m_10m);
            else if (visitLength > 600 && visitLength <= 1800) sessionAggrStatAccumulator.add(Constants.TIME_PERIOD_10m_30m);
            else if (visitLength > 1800) sessionAggrStatAccumulator.add(Constants.TIME_PERIOD_30m);

            if (stepLength >= 1 && stepLength <= 3) sessionAggrStatAccumulator.add(Constants.STEP_PERIOD_1_3);
            else if (stepLength >= 4 && stepLength <= 6) sessionAggrStatAccumulator.add(Constants.STEP_PERIOD_4_6);
            else if (stepLength >= 7 && stepLength <= 9) sessionAggrStatAccumulator.add(Constants.STEP_PERIOD_7_9);
            else if (stepLength >= 10 && stepLength <= 30) sessionAggrStatAccumulator.add(Constants.STEP_PERIOD_10_30);
            else if (stepLength > 30 && stepLength <= 60) sessionAggrStatAccumulator.add(Constants.STEP_PERIOD_30_60);
            else if (stepLength > 60) sessionAggrStatAccumulator.add(Constants.STEP_PERIOD_60);

            return true;
        });
    }

    private static JavaPairRDD<String, Row> getFilterFullInfoRDD(JavaPairRDD<String, String> filteredSessionRDD, 
            JavaPairRDD<String, Row> sessionInfoPairRDD) {
        return filteredSessionRDD.join(sessionInfoPairRDD).mapToPair(tuple -> new Tuple2<>(tuple._1, tuple._2._2));
    }

    private static void randomExtractSession(final Long taskId, JavaPairRDD<String, String> filteredSessionRDD, 
            JavaPairRDD<String, Row> sessionInfoPairRDD) {
        
        final JavaPairRDD<String, String> mapDataRDD = filteredSessionRDD.mapToPair(tuple -> {
            String info = tuple._2;
            String startTime = StringUtils.getFieldFromConcatString(info, "\\|", Constants.FIELD_START_TIME);
            String formatStartTime = DateUtils.getDateHour(startTime);
            return new Tuple2<>(formatStartTime, info);
        });

        Map<String, Long> mapCount = mapDataRDD.countByKey();

        Map<String, Map<String, Long>> dateHourCountMap = new HashMap<>();
        for (Map.Entry<String, Long> entry : mapCount.entrySet()) {
            String date = entry.getKey().split("_")[0];
            String hour = entry.getKey().split("_")[1];
            Map<String, Long> hourCount = dateHourCountMap.computeIfAbsent(date, k -> new HashMap<>());
            hourCount.put(hour, entry.getValue());
        }

        if (dateHourCountMap.isEmpty()) {
            return;
        }

        int countPerday = 100 / dateHourCountMap.size();
        Random random = new Random();
        final Map<String, Map<String, List<Long>>> dateRandomExtractMap = new HashMap<>();

        for (Map.Entry<String, Map<String, Long>> dateHourCount : dateHourCountMap.entrySet()) {
            String date = dateHourCount.getKey();
            Long sessionCount = dateHourCount.getValue().values().stream().mapToLong(Long::longValue).sum();
            
            Map<String, List<Long>> dayExtactMap = dateRandomExtractMap.computeIfAbsent(date, k -> new HashMap<>());

            for (Map.Entry<String, Long> hourCountMap : dateHourCount.getValue().entrySet()) {
                int extractSize = (int) ((double) hourCountMap.getValue() / sessionCount * countPerday);
                extractSize = Math.min(extractSize, hourCountMap.getValue().intValue());

                List<Long> indexList = dayExtactMap.computeIfAbsent(hourCountMap.getKey(), k -> new ArrayList<>());

                for (int i = 0; i < extractSize; i++) {
                    int index = random.nextInt(hourCountMap.getValue().intValue());
                    while (indexList.contains(Long.valueOf(index))) {
                        index = random.nextInt(hourCountMap.getValue().intValue());
                    }
                    indexList.add(Long.valueOf(index));
                }
            }
        }

        JavaPairRDD<String, Iterable<String>> time2GroupRDD = mapDataRDD.groupByKey();

        JavaPairRDD<String, String> sessionIds = time2GroupRDD.flatMapToPair(new PairFlatMapFunction<Tuple2<String, Iterable<String>>, String, String>() {
            @Override
            public Iterator<Tuple2<String, String>> call(Tuple2<String, Iterable<String>> tuple) {
                String dateStr = tuple._1;
                String date = dateStr.split("_")[0];
                String hour = dateStr.split("_")[1];
                List<Tuple2<String, String>> sessionIdsList = new ArrayList<>();
                List<SessionRandomExtract> sessionRandomExtractList = new ArrayList<>();
                
                List<Long> indexList = dateRandomExtractMap.getOrDefault(date, new HashMap<>()).get(hour);
                if (indexList == null) indexList = new ArrayList<>();

                int index = 0;
                for (String infos : tuple._2) {
                    if (indexList.contains(Long.valueOf(index))) {
                        SessionRandomExtract sessionRandomExtract = new SessionRandomExtract();
                        final String sessionId = StringUtils.getFieldFromConcatString(infos, "\\|", Constants.FIELD_SESSIONID);
                        String startTime = StringUtils.getFieldFromConcatString(infos, "\\|", Constants.FIELD_START_TIME);
                        String searchKeyWards = StringUtils.getFieldFromConcatString(infos, "\\|", Constants.FIELD_SERACH_KEYWORDS);
                        String clickCategoryIds = StringUtils.getFieldFromConcatString(infos, "\\|", Constants.FIELD_CLICK_CATEGORYIDS);
                        sessionRandomExtract.set(taskId, sessionId, startTime, searchKeyWards, clickCategoryIds);
                        sessionRandomExtractList.add(sessionRandomExtract);
                        sessionIdsList.add(new Tuple2<>(sessionId, sessionId));
                    }
                    index++;
                }
                
                if (!sessionRandomExtractList.isEmpty()) {
                    DaoFactory.getSessionRandomExtractDao().batchInsert(sessionRandomExtractList);
                }
                
                return sessionIdsList.iterator();
            }
        });

        JavaPairRDD<String, Tuple2<String, Row>> sessionDetailRDD = sessionIds.join(sessionInfoPairRDD);
        sessionDetailRDD.foreachPartition(new VoidFunction<Iterator<Tuple2<String, Tuple2<String, Row>>>>() {
            @Override
            public void call(Iterator<Tuple2<String, Tuple2<String, Row>>> iterator) {
                List<SessionDetail> sessionDetailList = new ArrayList<>();
                while (iterator.hasNext()) {
                    Tuple2<String, Tuple2<String, Row>> tuple = iterator.next();
                    Row row = tuple._2._2;
                    String sessionId = tuple._1;
                    Long userId = row.getLong(1);
                    Long pageId = row.isNullAt(3) ? null : row.getLong(3);
                    String actionTime = row.getString(4);
                    String searchKeyWard = row.isNullAt(5) ? null : row.getString(5);
                    Long clickCategoryId = row.isNullAt(6) ? null : row.getLong(6);
                    Long clickProducetId = row.isNullAt(7) ? null : row.getLong(7);
                    String orderCategoryId = row.getString(8);
                    String orderProducetId = row.getString(9);
                    String payCategoryId = row.getString(10);
                    String payProducetId = row.getString(11);
                    
                    SessionDetail sessionDetail = new SessionDetail();
                    sessionDetail.set(taskId, userId, sessionId, pageId, actionTime, searchKeyWard, 
                            clickCategoryId, clickProducetId, orderCategoryId, orderProducetId, payCategoryId, payProducetId);
                    sessionDetailList.add(sessionDetail);
                }
                if (!sessionDetailList.isEmpty()) {
                    DaoFactory.getSessionDetailDao().batchInsert(sessionDetailList);
                }
            }
        });
    }

    private static void calculateAndPersist(String value, Long taskId) {
        Long sessionCount = Long.valueOf(StringUtils.getFieldFromConcatString(value, "\\|", Constants.SESSION_COUNT));

        if (sessionCount == 0) {
            return;
        }

        Double visit_Length_1s_3s = Double.valueOf(StringUtils.getFieldFromConcatString(value, "\\|", Constants.TIME_PERIOD_1s_3s));
        Double visit_Length_4s_6s = Double.valueOf(StringUtils.getFieldFromConcatString(value, "\\|", Constants.TIME_PERIOD_4s_6s));
        Double visit_Length_7s_9s = Double.valueOf(StringUtils.getFieldFromConcatString(value, "\\|", Constants.TIME_PERIOD_7s_9s));
        Double visit_Length_10s_30s = Double.valueOf(StringUtils.getFieldFromConcatString(value, "\\|", Constants.TIME_PERIOD_10s_30s));
        Double visit_Length_30s_60s = Double.valueOf(StringUtils.getFieldFromConcatString(value, "\\|", Constants.TIME_PERIOD_30s_60s));
        Double visit_Length_1m_3m = Double.valueOf(StringUtils.getFieldFromConcatString(value, "\\|", Constants.TIME_PERIOD_1m_3m));
        Double visit_Length_3m_10m = Double.valueOf(StringUtils.getFieldFromConcatString(value, "\\|", Constants.TIME_PERIOD_3m_10m));
        Double visit_Length_10m_30m = Double.valueOf(StringUtils.getFieldFromConcatString(value, "\\|", Constants.TIME_PERIOD_10m_30m));
        Double visit_Length_30m = Double.valueOf(StringUtils.getFieldFromConcatString(value, "\\|", Constants.TIME_PERIOD_30m));

        Double step_Length_1_3 = Double.valueOf(StringUtils.getFieldFromConcatString(value, "\\|", Constants.STEP_PERIOD_1_3));
        Double step_Length_4_6 = Double.valueOf(StringUtils.getFieldFromConcatString(value, "\\|", Constants.STEP_PERIOD_4_6));
        Double step_Length_7_9 = Double.valueOf(StringUtils.getFieldFromConcatString(value, "\\|", Constants.STEP_PERIOD_7_9));
        Double step_Length_10_30 = Double.valueOf(StringUtils.getFieldFromConcatString(value, "\\|", Constants.STEP_PERIOD_10_30));
        Double step_Length_30_60 = Double.valueOf(StringUtils.getFieldFromConcatString(value, "\\|", Constants.STEP_PERIOD_30_60));
        Double step_Length_60 = Double.valueOf(StringUtils.getFieldFromConcatString(value, "\\|", Constants.STEP_PERIOD_60));

        double visit_Length_1s_3s_ratio = NumberUtils.formatDouble(visit_Length_1s_3s / sessionCount, 3);
        double visit_Length_4s_6s_ratio = NumberUtils.formatDouble(visit_Length_4s_6s / sessionCount, 3);
        double visit_Length_7s_9s_ratio = NumberUtils.formatDouble(visit_Length_7s_9s / sessionCount, 3);
        double visit_Length_10s_30s_ratio = NumberUtils.formatDouble(visit_Length_10s_30s / sessionCount, 3);
        double visit_Length_30s_60s_ratio = NumberUtils.formatDouble(visit_Length_30s_60s / sessionCount, 3);
        double visit_Length_1m_3m_ratio = NumberUtils.formatDouble(visit_Length_1m_3m / sessionCount, 3);
        double visit_Length_3m_10m_ratio = NumberUtils.formatDouble(visit_Length_3m_10m / sessionCount, 3);
        double visit_Length_10m_30m_ratio = NumberUtils.formatDouble(visit_Length_10m_30m / sessionCount, 3);
        double visit_Length_30m_ratio = NumberUtils.formatDouble(visit_Length_30m / sessionCount, 3);

        double step_Length_1_3_ratio = NumberUtils.formatDouble(step_Length_1_3 / sessionCount, 3);
        double step_Length_4_6_ratio = NumberUtils.formatDouble(step_Length_4_6 / sessionCount, 3);
        double step_Length_7_9_ratio = NumberUtils.formatDouble(step_Length_7_9 / sessionCount, 3);
        double step_Length_10_30_ratio = NumberUtils.formatDouble(step_Length_10_30 / sessionCount, 3);
        double step_Length_30_60_ratio = NumberUtils.formatDouble(step_Length_30_60 / sessionCount, 3);
        double step_Length_60_ratio = NumberUtils.formatDouble(step_Length_60 / sessionCount, 3);

        SessionAggrStat sessionAggrStat = new SessionAggrStat();
        sessionAggrStat.set(taskId, sessionCount, visit_Length_1s_3s_ratio, visit_Length_4s_6s_ratio,
                visit_Length_7s_9s_ratio, visit_Length_10s_30s_ratio, visit_Length_30s_60s_ratio,
                visit_Length_1m_3m_ratio, visit_Length_3m_10m_ratio, visit_Length_10m_30m_ratio, visit_Length_30m_ratio,
                step_Length_1_3_ratio, step_Length_4_6_ratio, step_Length_7_9_ratio, step_Length_10_30_ratio, 
                step_Length_30_60_ratio, step_Length_60_ratio);
        
        List<SessionAggrStat> sessionAggrStatList = new ArrayList<>();
        sessionAggrStatList.add(sessionAggrStat);
        DaoFactory.getSessionAggrStatDao().batchInsert(sessionAggrStatList);
    }

    private static List<Tuple2<CategorySortKey, String>> getTop10Category(Long taskId, JavaPairRDD<String, Row> sessionId2DetailRDD) {
        JavaPairRDD<Long, Long> categoryRDD = sessionId2DetailRDD.flatMapToPair(new PairFlatMapFunction<Tuple2<String, Row>, Long, Long>() {
            @Override
            public Iterator<Tuple2<Long, Long>> call(Tuple2<String, Row> tuple) {
                Row row = tuple._2;
                List<Tuple2<Long, Long>> visitCategoryList = new ArrayList<>();
                
                Long clickCategoryId = row.isNullAt(6) ? null : row.getLong(6);
                if (clickCategoryId != null) {
                    visitCategoryList.add(new Tuple2<>(clickCategoryId, clickCategoryId));
                }

                if (row.get(8) != null) {
                    String[] orderCategoryIdsSplited = row.getString(8).split(",");
                    for (String orderCategoryId : orderCategoryIdsSplited) {
                        visitCategoryList.add(new Tuple2<>(Long.valueOf(orderCategoryId), Long.valueOf(orderCategoryId)));
                    }
                }

                if (row.get(10) != null) {
                    String[] payCategoryIdsSplited = row.getString(10).split(",");
                    for (String payCategoryId : payCategoryIdsSplited) {
                        visitCategoryList.add(new Tuple2<>(Long.valueOf(payCategoryId), Long.valueOf(payCategoryId)));
                    }
                }
                return visitCategoryList.iterator();
            }
        });

        categoryRDD = categoryRDD.distinct();

        JavaPairRDD<Long, Long> clickCategoryRDD = getLClickCategoryRDD(sessionId2DetailRDD);
        JavaPairRDD<Long, Long> orderCategoryRDD = getOrderCategoryRDD(sessionId2DetailRDD);
        JavaPairRDD<Long, Long> payCategoryRDD = getPayCategoryRDD(sessionId2DetailRDD);

        JavaPairRDD<Long, String> categoryCountRDD = joinCategoryAndData(categoryRDD, clickCategoryRDD, orderCategoryRDD, payCategoryRDD);

        JavaPairRDD<CategorySortKey, String> sortKeyCountRDD = categoryCountRDD.mapToPair(tuple -> {
            String countInfo = tuple._2;
            Long clickCount = Long.valueOf(StringUtils.getFieldFromConcatString(countInfo, "\\|", Constants.FIELD_CLICK_CATEGORY));
            Long orderCount = Long.valueOf(StringUtils.getFieldFromConcatString(countInfo, "\\|", Constants.FIELD_ORDER_CATEGORY));
            Long payCount = Long.valueOf(StringUtils.getFieldFromConcatString(countInfo, "\\|", Constants.FIELD_PAY_CATEGORY));
            CategorySortKey key = new CategorySortKey();
            key.set(clickCount, orderCount, payCount);
            return new Tuple2<>(key, countInfo);
        });

        JavaPairRDD<CategorySortKey, String> sortedCategoryRDD = sortKeyCountRDD.sortByKey(false);
        List<Tuple2<CategorySortKey, String>> top10CategoryList = sortedCategoryRDD.take(10);

        List<Top10Category> top10Categories = new ArrayList<>();
        for (Tuple2<CategorySortKey, String> tuple : top10CategoryList) {
            String countInfo = tuple._2;
            Long categoryId = Long.valueOf(StringUtils.getFieldFromConcatString(countInfo, "\\|", Constants.FIELD_CATEGORY_ID));
            Long clickCount = Long.valueOf(StringUtils.getFieldFromConcatString(countInfo, "\\|", Constants.FIELD_CLICK_CATEGORY));
            Long orderCount = Long.valueOf(StringUtils.getFieldFromConcatString(countInfo, "\\|", Constants.FIELD_ORDER_CATEGORY));
            Long payCount = Long.valueOf(StringUtils.getFieldFromConcatString(countInfo, "\\|", Constants.FIELD_PAY_CATEGORY));
            
            Top10Category top10Category = new Top10Category();
            top10Category.set(taskId, categoryId, clickCount, orderCount, payCount);
            top10Categories.add(top10Category);
        }
        
        DaoFactory.getTop10CategoryDao().batchInsert(top10Categories);
        return top10CategoryList;
    }

    private static JavaPairRDD<Long, String> joinCategoryAndData(JavaPairRDD<Long, Long> categoryRDD, 
            JavaPairRDD<Long, Long> clickCategoryRDD, JavaPairRDD<Long, Long> orderCategoryRDD, 
            JavaPairRDD<Long, Long> payCategoryRDD) {
        
        JavaPairRDD<Long, Tuple2<Long, Optional<Long>>> tmpJoinRDD = categoryRDD.leftOuterJoin(clickCategoryRDD);
        
        JavaPairRDD<Long, String> tmpRDD = tmpJoinRDD.mapToPair(tuple -> {
            Long categoryId = tuple._1;
            Optional<Long> clickIOptional = tuple._2._2;
            Long clickCount = clickIOptional.isPresent() ? clickIOptional.get() : 0L;
            String value = Constants.FIELD_CATEGORY_ID + "=" + categoryId + "|" + Constants.FIELD_CLICK_CATEGORY + "=" + clickCount;
            return new Tuple2<>(categoryId, value);
        });

        tmpRDD = tmpRDD.leftOuterJoin(orderCategoryRDD).mapToPair(tuple -> {
            Long categoryId = tuple._1;
            Optional<Long> orderOptional = tuple._2._2;
            Long orderCount = orderOptional.isPresent() ? orderOptional.get() : 0L;
            String value = tuple._2._1 + "|" + Constants.FIELD_ORDER_CATEGORY + "=" + orderCount;
            return new Tuple2<>(categoryId, value);
        });

        tmpRDD = tmpRDD.leftOuterJoin(payCategoryRDD).mapToPair(tuple -> {
            Long categoryId = tuple._1;
            Optional<Long> payOptional = tuple._2._2;
            Long payCount = payOptional.isPresent() ? payOptional.get() : 0L;
            String value = tuple._2._1 + "|" + Constants.FIELD_PAY_CATEGORY + "=" + payCount;
            return new Tuple2<>(categoryId, value);
        });

        return tmpRDD;
    }

    private static JavaPairRDD<Long, Long> getLClickCategoryRDD(JavaPairRDD<String, Row> sessionId2DetailRDD) {
        return sessionId2DetailRDD.flatMapToPair(new PairFlatMapFunction<Tuple2<String, Row>, Long, Long>() {
            @Override
            public Iterator<Tuple2<Long, Long>> call(Tuple2<String, Row> tuple) {
                Row row = tuple._2;
                List<Tuple2<Long, Long>> list = new ArrayList<>();
                Long clickCategoryId = row.isNullAt(6) ? null : row.getLong(6);
                if (clickCategoryId != null) {
                    list.add(new Tuple2<>(clickCategoryId, 1L));
                }
                return list.iterator();
            }
        }).reduceByKey(Long::sum);
    }

    private static JavaPairRDD<Long, Long> getOrderCategoryRDD(JavaPairRDD<String, Row> sessionId2DetailRDD) {
        return sessionId2DetailRDD.flatMapToPair(new PairFlatMapFunction<Tuple2<String, Row>, Long, Long>() {
            @Override
            public Iterator<Tuple2<Long, Long>> call(Tuple2<String, Row> tuple) {
                Row row = tuple._2;
                List<Tuple2<Long, Long>> list = new ArrayList<>();
                if (row.get(8) != null) {
                    String[] orderCategoryIdsSplited = row.getString(8).split(",");
                    for (String orderCategoryId : orderCategoryIdsSplited) {
                        list.add(new Tuple2<>(Long.valueOf(orderCategoryId), 1L));
                    }
                }
                return list.iterator();
            }
        }).reduceByKey(Long::sum);
    }

    private static JavaPairRDD<Long, Long> getPayCategoryRDD(JavaPairRDD<String, Row> sessionId2DetailRDD) {
        return sessionId2DetailRDD.flatMapToPair(new PairFlatMapFunction<Tuple2<String, Row>, Long, Long>() {
            @Override
            public Iterator<Tuple2<Long, Long>> call(Tuple2<String, Row> tuple) {
                Row row = tuple._2;
                List<Tuple2<Long, Long>> list = new ArrayList<>();
                if (row.get(10) != null) {
                    String[] payCategoryIdsSplited = row.getString(10).split(",");
                    for (String payCategoryId : payCategoryIdsSplited) {
                        list.add(new Tuple2<>(Long.valueOf(payCategoryId), 1L));
                    }
                }
                return list.iterator();
            }
        }).reduceByKey(Long::sum);
    }

    private static void getTop10Session(JavaSparkContext sc, Long taskId, JavaPairRDD<String, Row> sessionInfoPairRDD, 
            List<Tuple2<CategorySortKey, String>> top10CategoryIds) {
        
        Set<Long> top10CategoryIdSet = new HashSet<>();
        for (Tuple2<CategorySortKey, String> tuple : top10CategoryIds) {
            String countInfo = tuple._2;
            Long categoryId = Long.valueOf(StringUtils.getFieldFromConcatString(countInfo, "\\|", Constants.FIELD_CATEGORY_ID));
            top10CategoryIdSet.add(categoryId);
        }

        JavaPairRDD<Long, Tuple2<String, Row>> categorySessionRDD = sessionInfoPairRDD.flatMapToPair(new PairFlatMapFunction<Tuple2<String, Row>, Long, Tuple2<String, Row>>() {
            @Override
            public Iterator<Tuple2<Long, Tuple2<String, Row>>> call(Tuple2<String, Row> tuple) {
                String sessionId = tuple._1;
                Row row = tuple._2;
                List<Tuple2<Long, Tuple2<String, Row>>> list = new ArrayList<>();

                Long clickCategoryId = row.isNullAt(6) ? null : row.getLong(6);
                if (clickCategoryId != null && top10CategoryIdSet.contains(clickCategoryId)) {
                    list.add(new Tuple2<>(clickCategoryId, new Tuple2<>(sessionId, row)));
                }

                if (row.get(8) != null) {
                    String[] orderCategoryIdsSplited = row.getString(8).split(",");
                    for (String orderCategoryId : orderCategoryIdsSplited) {
                        Long categoryId = Long.valueOf(orderCategoryId);
                        if (top10CategoryIdSet.contains(categoryId)) {
                            list.add(new Tuple2<>(categoryId, new Tuple2<>(sessionId, row)));
                        }
                    }
                }

                if (row.get(10) != null) {
                    String[] payCategoryIdsSplited = row.getString(10).split(",");
                    for (String payCategoryId : payCategoryIdsSplited) {
                        Long categoryId = Long.valueOf(payCategoryId);
                        if (top10CategoryIdSet.contains(categoryId)) {
                            list.add(new Tuple2<>(categoryId, new Tuple2<>(sessionId, row)));
                        }
                    }
                }

                return list.iterator();
            }
        });

        JavaPairRDD<Tuple2<Long, String>, Long> categorySessionCountRDD = categorySessionRDD
                .mapToPair(tuple -> new Tuple2<>(new Tuple2<>(tuple._1, tuple._2._1), 1L))
                .reduceByKey(Long::sum);

        JavaPairRDD<Long, Tuple2<String, Long>> sessionCountRDD = categorySessionCountRDD
                .mapToPair(tuple -> new Tuple2<>(tuple._1._1, new Tuple2<>(tuple._1._2, tuple._2)));

        JavaPairRDD<Long, Iterable<Tuple2<String, Long>>> groupedRDD = sessionCountRDD.groupByKey();

        groupedRDD.foreachPartition(tupleIterator -> {
            List<Top10CategorySession> top10CategorySessionList = new ArrayList<>();
            
            while (tupleIterator.hasNext()) {
                Tuple2<Long, Iterable<Tuple2<String, Long>>> tuple = tupleIterator.next();
                Long categoryId = tuple._1;
                List<Tuple2<String, Long>> sessionCountList = new ArrayList<>();
                
                for (Tuple2<String, Long> sessionCount : tuple._2) {
                    sessionCountList.add(sessionCount);
                }
                
                sessionCountList.sort((a, b) -> Long.compare(b._2, a._2));
                
                int topN = Math.min(10, sessionCountList.size());
                for (int i = 0; i < topN; i++) {
                    Tuple2<String, Long> sessionCount = sessionCountList.get(i);
                    Top10CategorySession top10CategorySession = new Top10CategorySession();
                    top10CategorySession.set(taskId, categoryId, sessionCount._1, sessionCount._2);
                    top10CategorySessionList.add(top10CategorySession);
                }
            }
            
            if (!top10CategorySessionList.isEmpty()) {
                DaoFactory.getTop10CategorySessionDao().batchInsert(top10CategorySessionList);
            }
        });
    }
}