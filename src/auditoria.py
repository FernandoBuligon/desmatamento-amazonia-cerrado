"""Interpretação de respostas WFS sem presumir disponibilidade ou contagens."""
import xml.etree.ElementTree as ET

def interpretar(xml: str, status: int = 200) -> dict:
    result = {'http': status, 'camadas': [], 'campos': [], 'contagem': None, 'erros': []}
    try:
        root = ET.fromstring(xml)
    except ET.ParseError:
        result['erros'] = ['Resposta não XML: ' + xml[:500]]
        return result
    for node in root.iter():
        tag = node.tag.split('}')[-1]
        if tag in {'ExceptionText', 'ServiceException'}:
            result['erros'].append(''.join(node.itertext()).strip())
        if tag == 'FeatureType':
            result['camadas'].extend(n.text for n in node if n.tag.split('}')[-1] == 'Name')
        if tag == 'element' and 'name' in node.attrib:
            result['campos'].append(dict(node.attrib))
    n = root.get('numberMatched', root.get('numberOfFeatures'))
    if n is not None and n.isdigit(): result['contagem'] = int(n)
    return result
