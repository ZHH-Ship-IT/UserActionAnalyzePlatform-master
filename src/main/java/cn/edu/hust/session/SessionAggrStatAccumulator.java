package cn.edu.hust.session;

import cn.edu.hust.constant.Constants;
import cn.edu.hust.util.StringUtils;
import org.apache.spark.util.AccumulatorV2;

public class SessionAggrStatAccumulator extends AccumulatorV2<String, String> {
    
    private String value = "";
    
    public SessionAggrStatAccumulator() {
        this.value = Constants.SESSION_COUNT + "=0|"
                + Constants.TIME_PERIOD_1s_3s + "=0|"
                + Constants.TIME_PERIOD_4s_6s + "=0|"
                + Constants.TIME_PERIOD_7s_9s + "=0|"
                + Constants.TIME_PERIOD_10s_30s + "=0|"
                + Constants.TIME_PERIOD_30s_60s + "=0|"
                + Constants.TIME_PERIOD_1m_3m + "=0|"
                + Constants.TIME_PERIOD_3m_10m + "=0|"
                + Constants.TIME_PERIOD_10m_30m + "=0|"
                + Constants.TIME_PERIOD_30m + "=0|"
                + Constants.STEP_PERIOD_1_3 + "=0|"
                + Constants.STEP_PERIOD_4_6 + "=0|"
                + Constants.STEP_PERIOD_7_9 + "=0|"
                + Constants.STEP_PERIOD_10_30 + "=0|"
                + Constants.STEP_PERIOD_30_60 + "=0|"
                + Constants.STEP_PERIOD_60 + "=0";
    }
    
    @Override
    public boolean isZero() {
        String zero = Constants.SESSION_COUNT + "=0|"
                + Constants.TIME_PERIOD_1s_3s + "=0|"
                + Constants.TIME_PERIOD_4s_6s + "=0|"
                + Constants.TIME_PERIOD_7s_9s + "=0|"
                + Constants.TIME_PERIOD_10s_30s + "=0|"
                + Constants.TIME_PERIOD_30s_60s + "=0|"
                + Constants.TIME_PERIOD_1m_3m + "=0|"
                + Constants.TIME_PERIOD_3m_10m + "=0|"
                + Constants.TIME_PERIOD_10m_30m + "=0|"
                + Constants.TIME_PERIOD_30m + "=0|"
                + Constants.STEP_PERIOD_1_3 + "=0|"
                + Constants.STEP_PERIOD_4_6 + "=0|"
                + Constants.STEP_PERIOD_7_9 + "=0|"
                + Constants.STEP_PERIOD_10_30 + "=0|"
                + Constants.STEP_PERIOD_30_60 + "=0|"
                + Constants.STEP_PERIOD_60 + "=0";
        return zero.equals(this.value);
    }
    
    @Override
    public AccumulatorV2<String, String> copy() {
        SessionAggrStatAccumulator newAcc = new SessionAggrStatAccumulator();
        newAcc.value = this.value;
        return newAcc;
    }
    
    @Override
    public void reset() {
        this.value = Constants.SESSION_COUNT + "=0|"
                + Constants.TIME_PERIOD_1s_3s + "=0|"
                + Constants.TIME_PERIOD_4s_6s + "=0|"
                + Constants.TIME_PERIOD_7s_9s + "=0|"
                + Constants.TIME_PERIOD_10s_30s + "=0|"
                + Constants.TIME_PERIOD_30s_60s + "=0|"
                + Constants.TIME_PERIOD_1m_3m + "=0|"
                + Constants.TIME_PERIOD_3m_10m + "=0|"
                + Constants.TIME_PERIOD_10m_30m + "=0|"
                + Constants.TIME_PERIOD_30m + "=0|"
                + Constants.STEP_PERIOD_1_3 + "=0|"
                + Constants.STEP_PERIOD_4_6 + "=0|"
                + Constants.STEP_PERIOD_7_9 + "=0|"
                + Constants.STEP_PERIOD_10_30 + "=0|"
                + Constants.STEP_PERIOD_30_60 + "=0|"
                + Constants.STEP_PERIOD_60 + "=0";
    }
    
    @Override
    public void add(String v2) {
        if (StringUtils.isEmpty(value)) {
            value = v2;
            return;
        }
        String fieldValue = StringUtils.getFieldFromConcatString(value, "\\|", v2);
        if (fieldValue != null) {
            int newValue = Integer.valueOf(fieldValue) + 1;
            value = StringUtils.setFieldInConcatString(value, "\\|", v2, String.valueOf(newValue));
        }
    }
    
    @Override
    public void merge(AccumulatorV2<String, String> other) {
        if (other instanceof SessionAggrStatAccumulator) {
            SessionAggrStatAccumulator o = (SessionAggrStatAccumulator) other;
            String[] fields = o.value.split("\\|");
            for (String field : fields) {
                String[] kv = field.split("=");
                if (kv.length == 2) {
                    String key = kv[0];
                    int otherValue = Integer.parseInt(kv[1]);
                    String currentValue = StringUtils.getFieldFromConcatString(value, "\\|", key);
                    if (currentValue != null) {
                        int newValue = Integer.parseInt(currentValue) + otherValue;
                        value = StringUtils.setFieldInConcatString(value, "\\|", key, String.valueOf(newValue));
                    }
                }
            }
        }
    }
    
    @Override
    public String value() {
        return this.value;
    }
}