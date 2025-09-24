package com.fulan.ods.cache;

import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

public class GroupCache<T> {
	
	private Map<String,Map<String,T>> dataCache;
	
	public GroupCache(){
		this.dataCache = new HashMap<String,Map<String,T>>();
	}
	
	public void putElement(String firstKey,String secondKey,T value){
		this.getSecondMap(firstKey).put(secondKey, value);
	}
	
	public int removeElement(String firstKey,String secondKey){
		T obj = this.getSecondMap(firstKey).remove(secondKey);
		if(obj == null){
			return 1;
		}else{
			return 0;
		}
	}
	
	
	public Iterator<String> getFirstKeyIterator(){
		return this.dataCache.keySet().iterator();
	}
	
	public Iterator<String> getSecondKeyIterator(String firstKey){
		return this.getSecondMap(firstKey).keySet().iterator();
	}
	
	public T getElement(String firstKey,String secondKey){
		Map<String,T> secondMap = this.getSecondMap(firstKey);
		if(secondMap != null){
			return secondMap.get(secondKey);
		}else{
			return null;
		}
	}
	
	private Map<String,T> getSecondMap(String key){
		Map<String,T> secMap = this.dataCache.get(key);
		if(secMap == null){
			secMap = new HashMap<String,T>();
		}
		this.dataCache.put(key, secMap);
		
		return secMap;
	}
	
	public void foreach(GroupCacheIterCallback<T> callback) {
		Iterator<String> firstIter = this.getFirstKeyIterator();
		while(firstIter.hasNext()){
			String firstKey = firstIter.next();
			Iterator<String> secondIter = this.getSecondKeyIterator(firstKey);
			while(secondIter.hasNext()){
				String secondKey = secondIter.next();
				
				T val = this.getElement(firstKey, secondKey);
				callback.execute(firstKey, secondKey, val);
			}
		}
	}
	
}
