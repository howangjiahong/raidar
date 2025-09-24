package com.fulan.data.batch.gson;

import com.google.gson.Gson;
import com.google.gson.TypeAdapter;
import com.google.gson.TypeAdapterFactory;
import com.google.gson.reflect.TypeToken;


public class NullToEmptyAdapterFactory<T> implements TypeAdapterFactory {

    @SuppressWarnings("unchecked")
    public <T> TypeAdapter<T> create(Gson gson, TypeToken<T> type) {
        Class<T> rawType = (Class<T>) type.getRawType();
        if (rawType != String.class && rawType != Integer.class && rawType != Double.class && rawType != Float.class) {
            return null;
        }
        return (TypeAdapter<T>) new NullAdapter();
    }

}
