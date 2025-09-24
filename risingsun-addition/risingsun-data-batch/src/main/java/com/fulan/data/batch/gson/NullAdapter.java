package com.fulan.data.batch.gson;

import com.google.gson.TypeAdapter;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;
import com.google.gson.stream.JsonWriter;

import java.io.IOException;


public class NullAdapter extends TypeAdapter<Object> {

    @Override
    public Integer read(JsonReader reader) throws IOException {
        // TODO Auto-generated method stub

        if (reader.peek() == JsonToken.NULL) {
            reader.nextNull();
//			return 0;//null 反序列化为 0
            return null;// null 反序列化为 null
        }

        if (reader.peek() == JsonToken.STRING) {
            reader.nextString();
            return null;// 字符串""反序列化为null
        }
        return reader.nextInt();

    }

    @Override
    public void write(JsonWriter writer, Object value) throws IOException {
        // TODO Auto-generated method stub
        if (value == null) {
            writer.value("");// null 序列化为 ""
        } else {
//			if (value.getClass() == (String.class))
//				writer.value((String) value);
//			else //if(value.getClass() == (Integer.class))
            writer.value(String.valueOf(value));
        }
    }

}
