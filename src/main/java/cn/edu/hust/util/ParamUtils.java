package cn.edu.hust.util;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;

public class ParamUtils {

	public static Long getTaskIdFromArgs(String[] args) {
		try {
			if(args != null && args.length > 0) {
				return Long.valueOf(args[0]);
			}
		} catch (Exception e) {
			e.printStackTrace();
		}  
		return null;
	}
	
	public static String getParam(JSONObject jsonObject, String field) {
		if (jsonObject == null || field == null) {
			return null;
		}
		
		Object value = jsonObject.get(field);
		
		if (value instanceof JSONArray) {
			JSONArray jsonArray = (JSONArray) value;
			if(jsonArray != null && jsonArray.size() > 0) {
				return jsonArray.getString(0);
			}
		} else if (value instanceof String) {
			return (String) value;
		} else if (value != null) {
			return value.toString();
		}
		return null;
	}
	
}