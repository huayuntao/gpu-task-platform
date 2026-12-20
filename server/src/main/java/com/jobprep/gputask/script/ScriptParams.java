package com.jobprep.gputask.script;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.jobprep.gputask.common.ApiException;
import com.jobprep.gputask.pipeline.DatasetMapper;
import com.jobprep.gputask.pipeline.DatasetMapper.Dataset;
import org.springframework.stereotype.Component;

/**
 * 检查参数，再拼出要执行的命令。
 * 参数定义：{"epochs": {"type": "int", "min": 1, "max": 50, "default": 5}, "mode": {"type": "enum", "values": ["a", "b"], "default": "a"}}
 * 命令模板：["python", "train.py", "--epochs", "{epochs}"]
 * 类型是 dataset 时，值是“夜间道路 v1”这样的数据版本；命令里 {data} 换成数据的位置，{data.digest} 换成文件清单的哈希，脚本训练前核对。
 *
 * 命令始终是数组，不经过 shell，参数里即使有分号或反引号，也只会当成普通文字。
 */
@Component
public class ScriptParams {

    private static final int MAX_COMBINATIONS = 100;

    private final ObjectMapper om;

    private final DatasetMapper datasets;

    public ScriptParams(ObjectMapper om, DatasetMapper datasets) {
        this.om = om;
        this.datasets = datasets;
    }

    /** 参数的值转成 JSON 数组，比如把命令存下来。 */
    public String json(List<String> values) {
        return om.valueToTree(values).toString();
    }

    /** 检查用户填的参数：没填的用默认值，多余的、超范围的直接拒绝。 */
    public String check(Script script, Map<String, Object> input) {
        JsonNode defs = parse(script.params());
        Map<String, Object> given = input == null ? Map.of() : input;
        for (String name : given.keySet()) {
            if (!defs.has(name)) {
                throw ApiException.badRequest("脚本没有参数 " + name);
            }
        }
        ObjectNode out = om.createObjectNode();
        for (Iterator<Map.Entry<String, JsonNode>> it = defs.fields(); it.hasNext();) {
            Map.Entry<String, JsonNode> e = it.next();
            JsonNode def = e.getValue();
            JsonNode value = given.containsKey(e.getKey()) ? om.valueToTree(given.get(e.getKey())) : def.get("default");
            String error = value == null || value.isNull() ? "必填" : problem(def, value);
            if (error != null) {
                throw ApiException.badRequest("参数 " + e.getKey() + " 不正确：" + error);
            }
            out.set(e.getKey(), value);
        }
        return out.toString();
    }

    /** 值是数组的参数，每个值都要试；返回所有组合，每一组都检查过。 */
    public List<String> expand(Script script, Map<String, Object> input) {
        List<Map<String, Object>> all = List.of(Map.of());
        for (Map.Entry<String, Object> e : (input == null ? Map.<String, Object>of() : input).entrySet()) {
            List<?> values = e.getValue() instanceof List<?> list ? list : Collections.singletonList(e.getValue());
            // 先算数量再展开：几个很长的数组乘起来，能把内存撑爆
            if (values.isEmpty() || (long) all.size() * values.size() > MAX_COMBINATIONS) {
                throw ApiException.badRequest(values.isEmpty() ? "参数 " + e.getKey() + " 至少要有一个值"
                        : "一批最多 " + MAX_COMBINATIONS + " 个任务");
            }
            List<Map<String, Object>> next = new ArrayList<>();
            for (Map<String, Object> base : all) {
                for (Object value : values) {
                    Map<String, Object> one = new LinkedHashMap<>(base);
                    one.put(e.getKey(), value);
                    next.add(one);
                }
            }
            all = next;
        }
        return all.stream().map(one -> check(script, one)).distinct().toList();
    }

    /** 检查搜索范围，统一成 {"values": [...]} 或 {"min", "max", "int", "log"}。基准值必须在范围里，因为第一组就跑它。 */
    public JsonNode space(Script script, String baseline, Map<String, Object> given) {
        JsonNode defs = parse(script.params());
        JsonNode base = parse(baseline);
        ObjectNode out = om.createObjectNode();
        if (given == null || given.isEmpty()) {
            throw ApiException.badRequest("至少选一个要搜索的参数");
        }
        given.forEach((name, input) -> {
            JsonNode def = defs.get(name);
            JsonNode range = om.valueToTree(input);
            if (def == null) {
                throw ApiException.badRequest("脚本没有参数 " + name);
            }
            boolean isEnum = def.path("type").asText().equals("enum");
            List<JsonNode> ends = new ArrayList<>();
            (isEnum ? range.path("values") : om.createArrayNode().add(range.path("min")).add(range.path("max"))).forEach(ends::add);
            boolean wide = isEnum ? ends.size() > 1 : ends.get(0).asDouble() < ends.get(1).asDouble();
            if (!wide || ends.stream().anyMatch(v -> problem(def, v) != null)) {
                throw ApiException.badRequest("参数 " + name + " 的搜索范围不正确" + (isEnum ? "，至少要选两个值" : ""));
            }
            JsonNode b = base.get(name);
            if (isEnum ? !ends.contains(b) : b.asDouble() < ends.get(0).asDouble() || b.asDouble() > ends.get(1).asDouble()) {
                throw ApiException.badRequest("参数 " + name + " 的基准值要在搜索范围里");
            }
            ObjectNode one = out.putObject(name);
            if (isEnum) {
                one.putArray("values").addAll(ends);
            }
            else {
                one.set("min", ends.get(0));
                one.set("max", ends.get(1));
                one.put("int", def.get("type").asText().equals("int")).put("log", def.path("log").asBoolean());
            }
        });
        return out;
    }

    private String problem(JsonNode def, JsonNode value) {
        switch (def.path("type").asText()) {
            case "int", "float" -> {
                boolean isInt = def.get("type").asText().equals("int");
                if (isInt ? !value.isIntegralNumber() : !value.isNumber()) {
                    return isInt ? "要填整数" : "要填数字";
                }
                double v = value.asDouble();
                double min = def.get("min").asDouble();
                double max = def.get("max").asDouble();
                return v < min || v > max ? "范围是 " + def.get("min") + " 到 " + def.get("max") : null;
            }
            case "enum" -> {
                for (JsonNode option : def.get("values")) {
                    if (option.equals(value)) {
                        return null;
                    }
                }
                return "只能选 " + def.get("values");
            }
            case "dataset" -> {
                return value.isTextual() && datasets.findByLabel(value.asText()) != null ? null : "没有这个数据版本";
            }
            default -> throw new IllegalStateException("脚本登记的参数类型不支持：" + def);
        }
    }

    /** 把 {参数名} 换成实际的值。 */
    public List<String> buildCommand(Script script, String checkedParams) {
        JsonNode values = parse(checkedParams);
        JsonNode defs = parse(script.params());
        List<String> command = new ArrayList<>();
        for (JsonNode part : parse(script.command())) {
            String s = part.asText();
            if (!s.startsWith("{") || !s.endsWith("}")) {
                command.add(s);
                continue;
            }
            boolean digest = s.endsWith(".digest}");
            String name = s.substring(1, s.length() - (digest ? ".digest}".length() : 1));
            String value = values.get(name).asText();
            if (defs.path(name).path("type").asText().equals("dataset")) {
                Dataset d = datasets.findByLabel(value);
                value = digest ? d.digest() : d.path();
            }
            command.add(value);
        }
        return command;
    }

    /** 两份参数内容是否相同，不受字段顺序影响。 */
    public boolean same(String a, String b) {
        return parse(a).equals(parse(b));
    }

    private JsonNode parse(String json) {
        try {
            return om.readTree(json);
        }
        catch (JsonProcessingException e) {
            throw new IllegalStateException("数据库里的 JSON 格式不正确", e);
        }
    }
}
