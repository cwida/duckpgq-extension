#include "duckpgq/parser/parsed_data/alter_property_graph_info.hpp"

#include "duckdb/common/sql_identifier.hpp"

namespace duckdb {

unique_ptr<CreateInfo> AlterPropertyGraphInfo::Copy() const {
	auto result = make_uniq<AlterPropertyGraphInfo>(property_graph_name);
	CopyProperties(*result);
	CopyElementTables(*result);
	result->action = action;
	result->element_tables = element_tables;
	result->alter_vertex_table = alter_vertex_table;
	result->label = label;
	result->property_columns = property_columns;
	result->property_names = property_names;
	result->cascade = cascade;
	return std::move(result);
}

string AlterPropertyGraphInfo::ToString() const {
	string result = "ALTER PROPERTY GRAPH " + GetQualifiedName().ToString();
	switch (action) {
	case AlterPropertyGraphAction::ADD_TABLES:
		return result + ElementTablesToString("ADD ") + ";";
	case AlterPropertyGraphAction::DROP_VERTEX_TABLES:
	case AlterPropertyGraphAction::DROP_EDGE_TABLES: {
		result +=
		    action == AlterPropertyGraphAction::DROP_VERTEX_TABLES ? " DROP VERTEX TABLES (" : " DROP EDGE TABLES (";
		for (idx_t i = 0; i < element_tables.size(); i++) {
			result += (i > 0 ? ", " : "") + element_tables[i].ToString();
		}
		result += ")";
		break;
	}
	case AlterPropertyGraphAction::ADD_PROPERTIES:
	case AlterPropertyGraphAction::DROP_PROPERTIES: {
		bool add = action == AlterPropertyGraphAction::ADD_PROPERTIES;
		result += alter_vertex_table ? " ALTER VERTEX TABLE " : " ALTER EDGE TABLE ";
		result += element_tables[0].ToString() + " ALTER LABEL " + SQLIdentifier::ToString(label);
		result += add ? " ADD PROPERTIES (" : " DROP PROPERTIES (";
		for (idx_t i = 0; i < property_names.size(); i++) {
			result += i > 0 ? ", " : "";
			if (add) {
				result += PropertyGraphTable::PropertyToString(property_columns[i], property_names[i]);
			} else {
				result += SQLIdentifier::ToString(property_names[i]);
			}
		}
		result += ")";
		break;
	}
	}
	return result + (cascade ? " CASCADE;" : ";");
}

} // namespace duckdb
