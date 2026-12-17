#include "duckpgq/parser/subpath_element.hpp"
#include "duckpgq/parser/path_element.hpp"
#include "duckpgq/parser/path_reference.hpp"

namespace duckdb {

unique_ptr<PathReference> SubPath::Copy() {
	auto result = make_uniq<SubPath>(PGQPathReferenceType::SUBPATH);

	result->path_reference_type = path_reference_type;
	result->path_mode = path_mode;
	for (auto &path : path_list) {
		result->path_list.push_back(path->Copy());
	}
	if (where_clause) {
		result->where_clause = where_clause->Copy();
	}
	result->lower = lower;
	result->upper = upper;
	result->optional = optional;
	result->single_bind = single_bind;

	result->path_variable = path_variable;
	if (cost) {
		result->cost = cost->Copy();
	}

	return std::move(result);
}
bool SubPath::Equals(const PathReference *other_p) const {
	if (!PathReference::Equals(other_p)) {
		return false;
	}
	auto other = dynamic_cast<const SubPath *>(other_p);
	if (!other) {
		return false;
	}
	if (path_list.size() != other->path_list.size()) {
		return false;
	}

	for (idx_t i = 0; i < path_list.size(); i++) {
		if (!path_list[i]->Equals(other->path_list[i].get())) {
			return false;
		}
	}

	if (where_clause && other->where_clause.get()) {
		if (!ParsedExpression::Equals(where_clause, other->where_clause)) {
			return false;
		}
	}
	if ((where_clause && !other->where_clause.get()) || (!where_clause && other->where_clause.get())) {
		return false;
	}

	if (!ParsedExpression::Equals(cost, other->cost)) {
		return false;
	}

	if (path_mode != other->path_mode) {
		return false;
	}
	if (lower != other->lower) {
		return false;
	}
	if (upper != other->upper) {
		return false;
	}
	if (optional != other->optional) {
		return false;
	}
	if (single_bind != other->single_bind) {
		return false;
	}
	if (path_variable != other->path_variable) {
		return false;
	}
	return true;
}
void SubPath::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "path_mode", uint8_t(path_mode));
	serializer.WriteProperty(101, "path_list", path_list);
	serializer.WriteProperty(102, "single_bind", single_bind);
	serializer.WriteProperty(103, "lower", lower);
	serializer.WriteProperty(104, "upper", upper);
	serializer.WriteProperty(105, "where_clause", where_clause);
	serializer.WriteProperty(106, "path_variable", path_variable);
	serializer.WritePropertyWithDefault<bool>(107, "optional", optional, false);
	serializer.WritePropertyWithDefault(108, "cost", cost);
}

unique_ptr<PathReference> SubPath::Deserialize(Deserializer &deserializer) {
	auto result = make_uniq<SubPath>(PGQPathReferenceType::SUBPATH);
	uint8_t path_mode = uint8_t(PGQPathMode::NONE);
	deserializer.ReadProperty(100, "path_mode", path_mode);
	result->path_mode = PGQPathMode(path_mode);
	deserializer.ReadProperty(101, "path_list", result->path_list);
	deserializer.ReadProperty(102, "single_bind", result->single_bind);
	deserializer.ReadProperty(103, "lower", result->lower);
	deserializer.ReadProperty(104, "upper", result->upper);
	deserializer.ReadProperty(105, "where_clause", result->where_clause);
	deserializer.ReadProperty(106, "path_variable", result->path_variable);
	deserializer.ReadPropertyWithExplicitDefault<bool>(107, "optional", result->optional, false);
	deserializer.ReadPropertyWithDefault(108, "cost", result->cost);
	return std::move(result);
}
string SubPath::ToString() const {
	string result;
	path_variable.empty() ? result += "" : result += path_variable + " = ";
	if (path_list.size() == 1) {
		switch (path_list[0]->path_reference_type) {
		case PGQPathReferenceType::PATH_ELEMENT: {
			auto path_element = reinterpret_cast<PathElement *>(path_list[0].get());
			auto filler = path_element->FillerToString() + (where_clause ? " WHERE " + where_clause->ToString() : "") +
			              (cost ? " COST " + cost->ToString() : "");
			switch (path_element->match_type) {
			case PGQMatchType::MATCH_VERTEX:
				result += "(" + filler + ")";
				break;
			case PGQMatchType::MATCH_EDGE_ANY:
				result += "-[" + filler + "]-";
				break;
			case PGQMatchType::MATCH_EDGE_LEFT:
				result += "<-[" + filler + "]-";
				break;
			case PGQMatchType::MATCH_EDGE_RIGHT:
				result += "-[" + filler + "]->";
				break;
			case PGQMatchType::MATCH_EDGE_LEFT_RIGHT:
				result += "<-[" + filler + "]->";
				break;
			}
			break;
		}
		case PGQPathReferenceType::SUBPATH:
			result += " " + path_list[0]->ToString();
			break;
		case PGQPathReferenceType::UNKNOWN:
		default:
			throw InternalException("Unknown PathReferenceType found.");
		}
	}
	if (optional) {
		result += "?";
	} else if (lower != upper) {
		result += "{" + std::to_string(lower) + "," + std::to_string(upper) + "}";
	}
	return result;
}
} // namespace duckdb
