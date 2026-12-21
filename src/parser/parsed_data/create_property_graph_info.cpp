#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include <duckpgq/parser/parsed_data/create_property_graph_info.hpp>

namespace duckdb {

CreatePropertyGraphInfo::CreatePropertyGraphInfo() : CreateInfo(CatalogType::INVALID) {
}

CreatePropertyGraphInfo::CreatePropertyGraphInfo(string property_graph_name)
    : CreateInfo(CatalogType::INVALID), property_graph_name(std::move(property_graph_name)) {
}

unique_ptr<CreateInfo> CreatePropertyGraphInfo::Copy() const {
	auto result = make_uniq<CreatePropertyGraphInfo>(property_graph_name);
	CopyProperties(*result);
	result->verified = verified;
	CopyElementTables(*result);
	return std::move(result);
}

void CreatePropertyGraphInfo::CopyElementTables(CreatePropertyGraphInfo &result) const {
	auto register_labels = [&](const shared_ptr<PropertyGraphTable> &table) {
		for (auto &label : table->sub_labels) {
			result.label_map[label.GetIdentifierName()] = table;
		}
		result.label_map[table->main_label.GetIdentifierName()] = table;
	};
	for (auto &vertex_table : vertex_tables) {
		result.vertex_tables.push_back(vertex_table->Copy());
		register_labels(result.vertex_tables.back());
	}
	// A vertex table of an ALTER statement's edge may be absent (it is in the graph) and is then kept as it is.
	auto copied_vertex_table = [&](const shared_ptr<PropertyGraphTable> &vertex_table) {
		for (idx_t i = 0; i < vertex_tables.size(); i++) {
			if (vertex_tables[i] == vertex_table) {
				return result.vertex_tables[i];
			}
		}
		return vertex_table;
	};
	for (auto &edge_table : edge_tables) {
		auto copy = edge_table->Copy();
		copy->source_pg_table = copied_vertex_table(edge_table->source_pg_table);
		copy->destination_pg_table = copied_vertex_table(edge_table->destination_pg_table);
		register_labels(copy);
		result.edge_tables.push_back(std::move(copy));
	}
}

static string ElementTableListToString(const vector<shared_ptr<PropertyGraphTable>> &tables) {
	string result = "(";
	for (idx_t i = 0; i < tables.size(); i++) {
		result += (i > 0 ? ", " : "") + tables[i]->ToString();
	}
	return result + ")";
}

string CreatePropertyGraphInfo::ElementTablesToString(const string &prefix) const {
	string result;
	if (!vertex_tables.empty()) {
		result += " " + prefix + "VERTEX TABLES " + ElementTableListToString(vertex_tables);
	}
	if (!edge_tables.empty()) {
		result += " " + prefix + "EDGE TABLES " + ElementTableListToString(edge_tables);
	}
	return result;
}

string CreatePropertyGraphInfo::ToString() const {
	string result = "CREATE ";
	if (on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		result += "OR REPLACE ";
	}
	result += "PROPERTY GRAPH ";
	if (on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
		result += "IF NOT EXISTS ";
	}
	return result + GetQualifiedName().ToString() + ElementTablesToString("") + ";";
}

void CreatePropertyGraphInfo::Serialize(Serializer &serializer) const {
	serializer.WriteProperty<string>(100, "property_graph_name", property_graph_name);
	serializer.WriteList(101, "vertex_tables", vertex_tables.size(), [&](Serializer::List &list, idx_t i) {
		auto &entry = vertex_tables[i];
		list.WriteObject([&](Serializer &obj) { entry->Serialize(obj); });
	});
	serializer.WriteList(102, "edge_tables", edge_tables.size(), [&](Serializer::List &list, idx_t i) {
		auto &entry = edge_tables[i];
		list.WriteObject([&](Serializer &obj) { entry->Serialize(obj); });
	});
	serializer.WriteProperty(103, "label_map", label_map);
	serializer.WritePropertyWithDefault(104, "verified", verified, false);
}

unique_ptr<CreateInfo> CreatePropertyGraphInfo::Deserialize(Deserializer &deserializer) {
	auto result = make_uniq<CreatePropertyGraphInfo>();
	deserializer.ReadProperty<string>(100, "property_graph_name", result->property_graph_name);

	deserializer.ReadList(101, "vertex_tables", [&](Deserializer::List &list, idx_t i) {
		list.ReadObject([&](Deserializer &obj) { result->vertex_tables[i]->Deserialize(obj); });
	});

	deserializer.ReadProperty(103, "label_map", result->label_map);
	deserializer.ReadPropertyWithExplicitDefault(104, "verified", result->verified, false);
	return std::move(result);
}

} // namespace duckdb
