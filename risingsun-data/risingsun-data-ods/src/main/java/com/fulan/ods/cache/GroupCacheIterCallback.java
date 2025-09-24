package com.fulan.ods.cache;

public interface GroupCacheIterCallback<T> {
	public void execute(String firstKey,String secondKey,T val) ;
}
